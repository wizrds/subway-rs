use std::sync::Arc;

#[cfg(feature = "json")]
use crate::codec::Json;
use crate::{topic::Topic, transport::Transport};

/// A cloneable handle around a shared [`Transport`](crate::transport::Transport).
#[derive(Clone)]
pub struct Bus {
    transport: Arc<dyn Transport>,
}

impl Bus {
    /// Creates a new `Bus` wrapping `transport`.
    pub fn new<T>(transport: T) -> Self
    where
        T: Transport + 'static,
    {
        Self {
            transport: Arc::new(transport),
        }
    }

    /// Creates a new `Bus` from an already shared [`Transport`](crate::transport::Transport).
    pub fn from_arc(transport: Arc<dyn Transport>) -> Self {
        Self { transport }
    }

    /// Returns a [`Topic`](crate::topic::Topic) for `key`, using the default [`Json`](crate::codec::Json) codec.
    #[cfg(feature = "json")]
    pub fn topic<M>(&self, key: impl Into<String>) -> Topic<M> {
        self.topic_with::<M, Json>(key)
    }

    /// Returns a [`Topic`](crate::topic::Topic) for `key`, using codec `C`.
    pub fn topic_with<M, C>(&self, key: impl Into<String>) -> Topic<M, C> {
        Topic::new(self.clone(), key.into())
    }

    pub(crate) fn transport(&self) -> &Arc<dyn Transport> {
        &self.transport
    }
}
