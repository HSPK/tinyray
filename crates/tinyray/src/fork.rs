/// Drop the value only in its creating process. In a fork child its mutexes
/// and runtime workers may belong to threads that no longer exist.
pub(crate) struct ProcessOwned<T> {
    pid: u32,
    value: std::mem::ManuallyDrop<T>,
}

impl<T> ProcessOwned<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            pid: std::process::id(),
            value: std::mem::ManuallyDrop::new(value),
        }
    }

    pub(crate) fn is_current(&self) -> bool {
        self.pid == std::process::id()
    }
}

impl<T: Clone> Clone for ProcessOwned<T> {
    fn clone(&self) -> Self {
        Self {
            pid: self.pid,
            value: self.value.clone(),
        }
    }
}

impl<T> std::ops::Deref for ProcessOwned<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> Drop for ProcessOwned<T> {
    fn drop(&mut self) {
        if self.is_current() {
            // SAFETY: this is the only path which destroys the wrapped value.
            unsafe { std::mem::ManuallyDrop::drop(&mut self.value) };
        }
    }
}
