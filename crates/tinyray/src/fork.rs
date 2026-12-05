use std::sync::atomic::{AtomicPtr, Ordering};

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

struct Entry<T> {
    pid: u32,
    value: T,
}

/// A process-lifetime singleton whose initializer and internal locks are
/// never inherited by a child. Published entries, like statics, never drop.
pub(crate) struct ProcessLocal<T>(AtomicPtr<Entry<T>>);

impl<T: Send + Sync> ProcessLocal<T> {
    pub(crate) const fn new() -> Self {
        Self(AtomicPtr::new(std::ptr::null_mut()))
    }

    pub(crate) fn get_or_init(&'static self, init: impl FnOnce() -> T) -> &'static T {
        self.get_or_init_after_fork(|_| init())
    }

    /// Multiple initializing threads may see the same inherited entry.
    pub(crate) fn get_or_init_after_fork(
        &'static self,
        init: impl FnOnce(Option<&'static T>) -> T,
    ) -> &'static T {
        let pid = std::process::id();
        let old = self.0.load(Ordering::Acquire);
        // Published pointers are never freed, including the parent's copy.
        let previous = unsafe { old.as_ref() };
        if let Some(entry) = previous {
            if entry.pid == pid {
                return &entry.value;
            }
        }
        let new = Box::into_raw(Box::new(Entry {
            pid,
            value: init(previous.map(|entry| &entry.value)),
        }));
        let installed = match self
            .0
            .compare_exchange(old, new, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => new,
            Err(winner) => {
                // Only unpublished candidates can lose a race in this process.
                unsafe { drop(Box::from_raw(new)) };
                winner
            }
        };
        unsafe { &(*installed).value }
    }
}
