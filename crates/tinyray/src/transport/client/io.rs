use super::*;

pub(super) async fn client_writer(
    connection: Arc<ClientConnection>,
    mut requests: mpsc::Receiver<WriteCommand>,
    mut writer: OwnedWriteHalf,
) {
    while let Some(request) = tokio::select! {
        biased;
        _ = connection.closed() => None,
        request = requests.recv() => request,
    } {
        if request
            .attempt
            .as_ref()
            .is_some_and(|id| !connection.mark_writing(id))
        {
            continue;
        }
        let frame = write_frame_bytes(&mut writer, &request.frame, MAX_RPC_FRAME_BYTES);
        tokio::pin!(frame);
        let write = std::future::poll_fn(|cx| {
            use std::task::Poll;
            if let Some(id) = &request.attempt {
                if !connection.resume_write(id) {
                    return Poll::Ready(Err(FrameError::Io(std::io::Error::other(
                        "write retired",
                    ))));
                }
            }
            let result = frame.as_mut().poll(cx);
            if result.is_pending() {
                if let Some(id) = &request.attempt {
                    connection.waiting_for_socket(id);
                }
            }
            result
        });
        let written = tokio::select! {
            biased;
            _ = connection.closed() => break,
            _ = tokio::time::sleep_until(request.deadline) => Err(()),
            result = write => Ok(result),
        };
        match written {
            Ok(Ok(())) => {
                if let Some(id) = &request.attempt {
                    connection.mark_written(id);
                }
            }
            Ok(Err(error)) => {
                let endpoint = connection.endpoint();
                connection.poison(
                    CallError::NotDelivered(format!(
                        "the request was not completely written to {endpoint}: {error}"
                    )),
                    CallError::OutcomeUnknown(format!(
                        "{endpoint} failed after a complete request was written: {error}"
                    )),
                    request.attempt.as_ref(),
                );
                break;
            }
            Err(_) => {
                let endpoint = connection.endpoint();
                connection.poison(
                    incomplete_write_timeout(&endpoint),
                    CallError::OutcomeUnknown(format!(
                        "{endpoint} failed after a complete request was written"
                    )),
                    request.attempt.as_ref(),
                );
                break;
            }
        }
    }
}

pub(super) async fn client_reader(
    connection: Arc<ClientConnection>,
    mut reader: OwnedReadHalf,
    writer: tokio::task::JoinHandle<()>,
    tracking: ClientTrackedFd,
    _admission: OwnedSemaphorePermit,
) {
    loop {
        let frame = tokio::select! {
            biased;
            _ = connection.closed() => break,
            frame = read_frame(&mut reader, MAX_RPC_FRAME_BYTES) => frame,
        };
        let bytes = match frame {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                connection.poison(
                    CallError::NotDelivered("peer closed before delivery".into()),
                    CallError::OutcomeUnknown("peer closed after delivery".into()),
                    None,
                );
                break;
            }
            Err(error) => {
                connection.poison(
                    CallError::NotDelivered(error.to_string()),
                    CallError::OutcomeUnknown(error.to_string()),
                    None,
                );
                break;
            }
        };
        let reply: RpcReply = match decode_message(&bytes) {
            Ok(reply) => reply,
            Err(error) => {
                connection.poison(
                    CallError::NotDelivered(error.to_string()),
                    CallError::OutcomeUnknown(error.to_string()),
                    None,
                );
                break;
            }
        };
        if reply.protocol != RPC_PROTOCOL {
            connection.poison(
                CallError::NotDelivered("reply protocol mismatch".into()),
                CallError::OutcomeUnknown("reply protocol mismatch".into()),
                None,
            );
            break;
        }
        if connection.route(reply) {
            break;
        }
    }
    // Both halves must stop using the fd before the connection slot is freed.
    let _ = writer.await;
    drop(tracking);
    drop(reader);
}

pub(super) async fn client_idle(connection: Arc<ClientConnection>) {
    loop {
        let activity = connection.activity.notified();
        if connection.poisoned.load(Ordering::Acquire) {
            return;
        }
        let deadline = {
            let state = connection.state.lock().unwrap();
            (state.is_quiescent()).then(|| state.last_activity + CLIENT_IDLE_TIMEOUT)
        };
        match deadline {
            Some(deadline) => {
                tokio::select! {
                    _ = connection.closed() => return,
                    _ = activity => continue,
                    _ = tokio::time::sleep_until(deadline) => {
                        connection.poison_if(
                            CallError::NotDelivered("idle connection expired".into()),
                            CallError::OutcomeUnknown("idle connection expired".into()),
                            None,
                            |state| state.is_quiescent() && state.last_activity + CLIENT_IDLE_TIMEOUT <= TokioInstant::now(),
                        );
                    }
                }
            }
            None => {
                tokio::select! {
                    _ = connection.closed() => return,
                    _ = activity => {}
                }
            }
        }
    }
}
