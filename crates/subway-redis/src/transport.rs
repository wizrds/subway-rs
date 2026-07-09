use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use redis::{AsyncCommands, Client, aio::ConnectionManager};
use subway_core::{Error, Transport};

/// A [`Transport`](subway_core::Transport) backed by Redis `PUBLISH`/`SUBSCRIBE`.
pub struct RedisTransport {
    client: Client,
    connection: ConnectionManager,
}

impl RedisTransport {
    /// Returns a new [`RedisTransportBuilder`](crate::RedisTransportBuilder).
    pub fn builder() -> RedisTransportBuilder {
        RedisTransportBuilder::default()
    }
}

#[async_trait]
impl Transport for RedisTransport {
    async fn publish_raw(&self, topic: &str, payload: Bytes) -> Result<(), Error> {
        self.connection
            .clone()
            .publish::<_, _, ()>(topic, payload.as_ref())
            .await
            .map_err(|e| Error::sourced_connection("failed to publish", Some(e)))
    }

    async fn subscribe_raw(&self, topic: &str) -> Result<BoxStream<'static, Bytes>, Error> {
        let mut pubsub = self.client
            .get_async_pubsub()
            .await
            .map_err(|e| Error::sourced_connection("failed to open pubsub connection", Some(e)))?;

        pubsub
            .subscribe(topic)
            .await
            .map_err(|e| Error::sourced_connection("failed to subscribe", Some(e)))?;

        Ok(
            pubsub
                .into_on_message()
                .map(|msg| Bytes::copy_from_slice(msg.get_payload_bytes()))
                .boxed()
        )
    }
}

/// Builds a [`RedisTransport`](crate::RedisTransport).
#[derive(Default)]
pub struct RedisTransportBuilder {
    url: Option<String>,
}

impl RedisTransportBuilder {
    /// Sets the Redis connection URL.
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Connects to Redis and returns the built [`RedisTransport`](crate::RedisTransport).
    pub async fn build(self) -> Result<RedisTransport, Error> {
        let client = Client::open(self.url.as_deref().expect("Redis URL must be provided"))
            .map_err(|e| Error::sourced_connection("failed to open redis client", Some(e)))?;

        let connection = ConnectionManager::new(client.clone())
            .await
            .map_err(|e| Error::sourced_connection("failed to connect to redis", Some(e)))?;

        Ok(RedisTransport { client, connection })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use subway_core::Bus;

    use super::*;

    #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Ping {
        seq: u64,
    }

    /// Requires a Redis server at `redis://127.0.0.1:6379`.
    /// Start one with `docker run --rm -p 6379:6379 redis:7`.
    #[tokio::test]
    #[ignore]
    async fn redis_transport_delivers_across_independent_instances() {
        let subscriber = RedisTransport::builder()
            .url("redis://127.0.0.1:6379")
            .build()
            .await
            .unwrap();

        let publisher = RedisTransport::builder()
            .url("redis://127.0.0.1:6379")
            .build()
            .await
            .unwrap();

        let subscriber_bus = Bus::new(subscriber);
        let publisher_bus = Bus::new(publisher);

        let mut subscription = subscriber_bus
            .topic::<Ping>("pings")
            .subscribe()
            .await
            .unwrap();

        // Redis SUBSCRIBE is asynchronous; give it a moment to register
        // before publishing, otherwise the publish may race ahead of it.
        tokio::time::sleep(Duration::from_millis(100)).await;

        publisher_bus
            .topic::<Ping>("pings")
            .publish(&Ping { seq: 1 })
            .await
            .unwrap();

        assert_eq!(
            subscription.next().await.unwrap().unwrap(),
            Ping { seq: 1 }
        );
    }
}
