use serde::Serialize;
use std::io::{self, Write};

/// Maximum UTF-8 bytes in a pool name.
pub const MAX_NAME: usize = 512;
/// Maximum compact JSON bytes in a member's published state.
pub const MAX_STATE: usize = 16 << 10;

pub fn check_pool_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("pool cannot be empty".into());
    }
    if name.len() > MAX_NAME {
        return Err(format!(
            "pool name is {} bytes; the limit is {MAX_NAME} bytes",
            name.len()
        ));
    }
    Ok(())
}

/// Use the serializer's exact escaping/number rules without allocating output.
pub fn serialized_len(value: &impl Serialize, limit: usize) -> Option<usize> {
    struct Counter {
        bytes: usize,
        limit: usize,
    }
    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.limit - self.bytes {
                return Err(io::Error::other("serialized value exceeds its limit"));
            }
            self.bytes += bytes.len();
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter { bytes: 0, limit };
    serde_json::to_writer(&mut counter, value).ok()?;
    Some(counter.bytes)
}
