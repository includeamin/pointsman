//! A value that can be replaced while it is being read, for config reload.

use std::sync::Arc;

pub struct Live<T>(std::sync::RwLock<Arc<T>>);

impl<T> Live<T> {
    pub fn new(value: T) -> Self {
        Self(std::sync::RwLock::new(Arc::new(value)))
    }

    /// The current value. It stays unchanged for as long as the caller holds it.
    pub fn get(&self) -> Arc<T> {
        // Nothing can panic while the lock is held, so poisoning is harmless.
        Arc::clone(
            &self
                .0
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Runs `use_it` on the current value, which cannot be replaced until it returns.
    pub fn with<R>(&self, use_it: impl FnOnce(&T) -> R) -> R {
        use_it(
            &self
                .0
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    pub fn replace(&self, value: T) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(value);
    }
}
