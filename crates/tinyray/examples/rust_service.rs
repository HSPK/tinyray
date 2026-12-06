use serde::Serialize;
use std::io;
use std::time::Duration;
use tinyray::{MemberBuilder, Router, ServiceError};

#[derive(Serialize)]
struct SeenContext {
    caller: String,
    caller_seated: Option<bool>,
    request_id: String,
}

#[derive(serde::Deserialize, Serialize)]
struct Job {
    task_id: String,
    step: u64,
    scores: Vec<f64>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let registry = args.next().unwrap_or_else(|| "127.0.0.1:8760".into());
    let pool = args.next().unwrap_or_else(|| "rust-service".into());
    let slot = args
        .next()
        .map(|value| value.parse())
        .transpose()?
        .unwrap_or(0);
    if args.next().is_some() {
        return Err("usage: rust_service [registry [pool [slot]]]".into());
    }

    let mut router = Router::new();
    let pong = std::sync::Arc::new(rmp_serde::to_vec_named("pong")?);
    router
        .raw("ping_raw", {
            let pong = pong.clone();
            move |_context, _payload| {
                let pong = pong.clone();
                async move { Ok(pong.as_ref().clone()) }
            }
        })?
        .typed_no_args("ping", |_context| async move { Ok("pong") })?
        .typed_arg("echo", |_context, value: serde_json::Value| async move {
            Ok(value)
        })?
        .typed_arg(
            "echo_bytes",
            |_context, value: Vec<u8>| async move { Ok(value) },
        )?
        .typed_arg("job", |_context, value: Job| async move { Ok(value) })?
        .typed_arg("bytes_len", |_context, value: Vec<u8>| async move {
            Ok(value.len())
        })?
        .typed_no_args("context", |context| async move {
            Ok(SeenContext {
                caller: context.caller.to_string(),
                caller_seated: context.caller_seated,
                request_id: context.request_id.to_string(),
            })
        })?
        .typed_arg("sleep_ms", |context, millis: u64| async move {
            tokio::select! {
                _ = context.cancellation.cancelled() => Err(ServiceError::Cancelled),
                _ = tokio::time::sleep(Duration::from_millis(millis)) => Ok(millis),
            }
        })?
        .typed_no_args::<(), _, _>("fail", |_context| async move {
            Err(ServiceError::remote("RustError", "expected Rust failure"))
        })?
        .typed_no_args::<(), _, _>("busy", |_context| async move {
            Err(ServiceError::Busy("method at capacity".into()))
        })?;

    let member = MemberBuilder::new(registry, pool, slot)
        .router(router)
        .join(Duration::from_secs(15))?;
    member.publish(
        Some(&serde_json::json!({"language": "rust"})),
        false,
        Some(true),
    )?;
    member.flush(Duration::from_secs(5))?;
    println!("READY {} {}", member.identity(), member.endpoint().unwrap());

    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    member.leave();
    Ok(())
}
