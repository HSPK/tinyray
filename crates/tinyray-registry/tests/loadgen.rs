use serde_json::{json, Value};
use std::process::Command;
use std::time::Duration;
use tinyray_proto::wire::{
    decode_message, read_frame, write_frame, RegistryEnvelope, RegistryEnvelopeHeader,
    MAX_REQUEST_FRAME_BYTES, MAX_RESPONSE_FRAME_BYTES, OP_BEAT_ACK,
};
use tokio::net::TcpListener;

#[tokio::test]
async fn loadgen_counts_members_and_refusals_and_stops_with_a_beat_in_flight() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let child = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_loadgen"))
            .args([
                "--endpoint",
                &endpoint,
                "--members",
                "1",
                "--seconds",
                "1",
                "--interval-ms",
                "1",
            ])
            .output()
            .unwrap()
    });
    let peer = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        for i in 1..=4 {
            let raw = read_frame(&mut stream, MAX_REQUEST_FRAME_BYTES)
                .await
                .unwrap()
                .unwrap();
            if i == 4 {
                // Leave this request unanswered. The run deadline must close the stream.
                assert!(read_frame(&mut stream, MAX_REQUEST_FRAME_BYTES)
                    .await
                    .unwrap()
                    .is_none());
                break;
            }
            let header: RegistryEnvelopeHeader = decode_message(&raw).unwrap();
            let pools = if i == 3 {
                json!({})
            } else {
                json!({"load": {
                    "version": i, "full": i == 1, "roster": 9,
                    "changed": [{"id": 0, "slot": 0, "incarnation": 1, "state": {"n": i}, "ready": true}]
                }})
            };
            let ack = json!({"protocol": tinyray_proto::PROTOCOL, "accepted": i != 3,
                "ttl_ms": 20000, "epoch": 1, "pools": pools});
            write_frame(
                &mut stream,
                &RegistryEnvelope::new(header.request_id, OP_BEAT_ACK, ack),
                MAX_RESPONSE_FRAME_BYTES,
            )
            .await
            .unwrap();
        }
    };
    // Dropping the peer also unblocks a regressed client, instead of hanging the test runner.
    let done = tokio::time::timeout(Duration::from_secs(5), peer).await;
    let output = child.await.unwrap();
    assert!(done.is_ok(), "loadgen did not stop at the run deadline");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["watcher_saw"], 1);
    assert_eq!(result["beats_ok"], 2);
    assert_eq!(result["beats_failed"], 1);
    assert_eq!(result["beats_refused"], 1);
    assert_eq!(result["beats_unfinished"], 1);
}
