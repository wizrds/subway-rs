use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;

use crate::errors::Error;

/// A byte-oriented transport for publishing and subscribing to topics.
#[async_trait]
pub trait Transport: Send + Sync {
    /// Publishes `payload` to all current subscribers of `topic`.
    async fn publish_raw(&self, topic: &str, payload: Bytes) -> Result<(), Error>;

    /// Subscribes to `topic`, returning a stream of payloads published to it.
    async fn subscribe_raw(
        &self,
        topic: &str,
    ) -> Result<BoxStream<'static, Result<Bytes, Error>>, Error>;

    async fn subscriber_count(&self, topic: &str) -> Result<usize, Error>;
}
