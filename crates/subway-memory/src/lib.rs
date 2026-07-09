#[allow(unused_extern_crates)]
extern crate self as subway_memory;

use std::{collections::HashMap, sync::Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use mea::broadcast::overflow::{self, RecvError, Sender};
use subway_core::{Error, Transport};

const DEFAULT_CAPACITY: usize = 1024;

/// An in-process [`Transport`](subway_core::Transport) backed by an
/// in-memory broadcast channel per topic.
pub struct InMemoryTransport {
    registry: Mutex<HashMap<String, Sender<Bytes>>>,
    capacity: usize,
}

impl InMemoryTransport {
    /// Creates a new `InMemoryTransport` with the default channel capacity.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_CAPACITY)
    }

    /// Creates a new `InMemoryTransport` with the given per-topic channel capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            registry: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    fn sender_for(&self, topic: &str) -> Sender<Bytes> {
        self.registry
            .lock()
            .unwrap()
            .entry(topic.to_string())
            .or_insert_with(|| overflow::channel(self.capacity).0)
            .clone()
    }
}

impl Default for InMemoryTransport {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Transport for InMemoryTransport {
    async fn publish_raw(&self, topic: &str, payload: Bytes) -> Result<(), Error> {
        self.sender_for(topic).send(payload);

        Ok(())
    }

    async fn subscribe_raw(&self, topic: &str) -> Result<BoxStream<'static, Bytes>, Error> {
        Ok(
            stream::unfold(
                self.sender_for(topic).subscribe(),
                |mut receiver| async move {
                    loop {
                        match receiver.recv().await {
                            Ok(bytes) => return Some((bytes, receiver)),
                            Err(RecvError::Lagged(_)) => continue,
                            Err(RecvError::Disconnected) => return None,
                        }
                    }
                },
            )
            .boxed()
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::StreamExt;
    use subway_core::Bus;

    use super::*;

    #[tokio::test]
    async fn fanout_two_subscribers_receive_the_same_message() {
        let transport = InMemoryTransport::new();

        let mut first = transport.subscribe_raw("topic").await.unwrap();
        let mut second = transport.subscribe_raw("topic").await.unwrap();

        transport
            .publish_raw("topic", Bytes::from_static(b"hello"))
            .await
            .unwrap();

        assert_eq!(first.next().await, Some(Bytes::from_static(b"hello")));
        assert_eq!(second.next().await, Some(Bytes::from_static(b"hello")));
    }

    #[tokio::test]
    async fn publish_with_no_subscribers_is_a_no_op() {
        assert!(
            InMemoryTransport::new()
                .publish_raw("empty", Bytes::from_static(b"hello"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn subscribing_after_a_publish_misses_the_earlier_message() {
        let transport = InMemoryTransport::new();

        transport
            .publish_raw("topic", Bytes::from_static(b"first"))
            .await
            .unwrap();

        let mut subscription = transport.subscribe_raw("topic").await.unwrap();

        transport
            .publish_raw("topic", Bytes::from_static(b"second"))
            .await
            .unwrap();

        assert_eq!(
            subscription.next().await,
            Some(Bytes::from_static(b"second"))
        );
    }

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Ping {
        seq: u64,
    }

    #[tokio::test]
    async fn typed_publish_and_subscribe_round_trip_in_order() {
        let bus = Bus::new(InMemoryTransport::new());
        let pings = bus.topic::<Ping>("pings");

        let mut subscription = pings.subscribe().await.unwrap();

        pings.publish(&Ping { seq: 1 }).await.unwrap();
        pings.publish(&Ping { seq: 2 }).await.unwrap();

        assert_eq!(
            subscription.next().await.unwrap().unwrap(),
            Ping { seq: 1 }
        );
        assert_eq!(
            subscription.next().await.unwrap().unwrap(),
            Ping { seq: 2 }
        );
    }

    #[tokio::test]
    async fn typed_fanout_two_subscribers_receive_the_same_message() {
        let bus = Bus::new(InMemoryTransport::new());
        let pings = bus.topic::<Ping>("pings");

        let mut first = pings.subscribe().await.unwrap();
        let mut second = pings.subscribe().await.unwrap();

        pings.publish(&Ping { seq: 7 }).await.unwrap();

        assert_eq!(first.next().await.unwrap().unwrap(), Ping { seq: 7 });
        assert_eq!(second.next().await.unwrap().unwrap(), Ping { seq: 7 });
    }

    #[tokio::test]
    async fn typed_subscribing_after_a_publish_misses_the_earlier_message() {
        let bus = Bus::new(InMemoryTransport::new());
        let pings = bus.topic::<Ping>("pings");

        pings.publish(&Ping { seq: 1 }).await.unwrap();

        let mut subscription = pings.subscribe().await.unwrap();

        pings.publish(&Ping { seq: 2 }).await.unwrap();

        assert_eq!(
            subscription.next().await.unwrap().unwrap(),
            Ping { seq: 2 }
        );
    }

    #[tokio::test]
    async fn decode_errors_are_surfaced_not_swallowed() {
        let transport = Arc::new(InMemoryTransport::new());
        let bus = Bus::from_arc(transport.clone());
        let pings = bus.topic::<Ping>("pings");

        let mut subscription = pings.subscribe().await.unwrap();

        transport
            .publish_raw("pings", Bytes::from_static(b"not json"))
            .await
            .unwrap();

        assert!(subscription.next().await.unwrap().is_err());
    }
}
