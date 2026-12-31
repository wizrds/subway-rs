use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{FutureExt, channel::mpsc::unbounded, future::BoxFuture, stream::BoxStream};
use futures_timeout::TimeoutFutureExt;
use redis::{
    AsyncCommands, Client, IntoConnectionInfo, ProtocolVersion,
    aio::{ConnectionManager, ConnectionManagerConfig},
    cmd,
};
use subway_core::{Error, Transport};

use crate::{
    push_receiver::PushReceiver, subscriptions::Subscriptions, unsubscriber::Unsubscriber,
};

const DEFAULT_CAPACITY: usize = 1024;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(5);

/// A [`Transport`](subway_core::Transport) backed by Redis `PUBLISH`/`SUBSCRIBE`.
pub struct RedisTransport {
    connection: ConnectionManager,
    subscriptions: Arc<Subscriptions>,
    timeout: Duration,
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
            .timeout(self.timeout)
            .await
            .map_err(|e| Error::sourced_connection("timed out while publishing", Some(e)))?
            .map_err(|e| Error::sourced_connection("failed to publish", Some(e)))
    }

    async fn subscribe_raw(
        &self,
        topic: &str,
    ) -> Result<BoxStream<'static, Result<Bytes, Error>>, Error> {
        async {
            let _change = self.subscriptions.begin_change().await;
            let subscription = self.subscriptions.subscribe(topic);

            if self.subscriptions.subscriber_count(topic) == 1 {
                self.connection
                    .clone()
                    .subscribe(topic)
                    .await
                    .map_err(|e| Error::sourced_connection("failed to subscribe", Some(e)))?;
            }

            Ok(subscription)
        }
        .timeout(self.timeout)
        .await
        .map_err(|e| Error::sourced_connection("timed out while subscribing", Some(e)))?
    }

    async fn subscriber_count(&self, topic: &str) -> Result<usize, Error> {
        Ok(
            cmd("PUBSUB")
                .arg("NUMSUB")
                .arg(topic)
                .query_async::<HashMap<String, usize>>(&mut self.connection.clone())
                .timeout(self.timeout)
                .await
                .map_err(|e| {
                    Error::sourced_connection("timed out while counting subscribers", Some(e))
                })?
                .map_err(|e| Error::sourced_connection("failed to count subscribers", Some(e)))?
                .into_values()
                .sum()
        )
    }
}

/// Builds a [`RedisTransport`](crate::RedisTransport).
pub struct RedisTransportBuilder {
    url: Option<String>,
    capacity: usize,
    timeout: Duration,
}

impl Default for RedisTransportBuilder {
    fn default() -> Self {
        Self {
            url: None,
            capacity: DEFAULT_CAPACITY,
            timeout: DEFAULT_TIMEOUT,
        }
    }
}

impl RedisTransportBuilder {
    /// Sets the Redis connection URL.
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    pub fn capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Connects to Redis and returns the built [`RedisTransport`](crate::RedisTransport).
    pub async fn build(
        self,
        spawn: impl FnOnce(BoxFuture<'static, ()>),
    ) -> Result<RedisTransport, Error> {
        let info = self
            .url
            .ok_or_else(|| Error::connection("a redis url is required"))?
            .into_connection_info()
            .map_err(|e| Error::sourced_connection("failed to read redis url", Some(e)))?;

        let client = Client::open(
            info.clone()
                .set_redis_settings(
                    info.redis_settings()
                        .clone()
                        .set_protocol(ProtocolVersion::RESP3),
                ),
        )
        .map_err(|e| Error::sourced_connection("failed to open redis client", Some(e)))?;

        client
            .get_multiplexed_async_connection()
            .timeout(self.timeout)
            .await
            .map_err(|e| Error::sourced_connection("timed out while connecting to redis", Some(e)))?
            .map_err(|e| Error::sourced_connection("failed to connect to redis", Some(e)))?;

        let (idle_sender, idle_receiver) = unbounded();
        let subscriptions = Arc::new(Subscriptions::new(self.capacity, idle_sender));

        let connection = ConnectionManager::new_lazy_with_config(
            client,
            ConnectionManagerConfig::new()
                .set_number_of_retries(usize::MAX)
                .set_max_delay(MAX_RECONNECT_DELAY)
                .set_response_timeout(Some(self.timeout))
                .set_push_sender(PushReceiver::new(Arc::downgrade(&subscriptions)))
                .set_automatic_resubscription(),
        )
        .map_err(|e| Error::sourced_connection("failed to connect to redis", Some(e)))?;

        spawn(
            Unsubscriber::new(
                connection.clone(),
                Arc::downgrade(&subscriptions),
                self.timeout,
                idle_receiver,
            )
            .run()
            .boxed(),
        );

        Ok(
            RedisTransport {
                connection,
                subscriptions,
                timeout: self.timeout,
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use futures::StreamExt;
    use serde::{Deserialize, Serialize};
    use subway_core::Bus;
    use tokio::{spawn, time::sleep};

    use super::*;

    const URL: &str = "redis://127.0.0.1:6379";

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Ping {
        seq: u64,
    }

    #[tokio::test]
    async fn building_without_a_url_is_an_error() {
        assert!(
            matches!(
                RedisTransport::builder()
                    .build(|_| {})
                    .await,
                Err(Error::Connection { .. })
            )
        );
    }

    #[tokio::test]
    async fn building_against_a_silent_server_times_out() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();

        assert!(
            matches!(
                RedisTransport::builder()
                    .url(format!("redis://{}", server.local_addr().unwrap()))
                    .timeout(Duration::from_millis(10))
                    .build(|_| {})
                    .await,
                Err(Error::Connection { message, .. })
                    if message == "timed out while connecting to redis"
            )
        );
    }

    /// Requires a Redis server at `redis://127.0.0.1:6379`.
    /// Start one with `docker run --rm -p 6379:6379 redis:7`.
    #[tokio::test]
    #[ignore]
    async fn redis_transport_delivers_across_independent_instances() {
        let subscriber_bus = Bus::new(
            RedisTransport::builder()
                .url(URL)
                .build(|task| {
                    spawn(task);
                })
                .await
                .unwrap(),
        );
        let publisher_bus = Bus::new(
            RedisTransport::builder()
                .url(URL)
                .build(|task| {
                    spawn(task);
                })
                .await
                .unwrap(),
        );

        let mut subscription = subscriber_bus
            .topic::<Ping>("pings")
            .subscribe()
            .await
            .unwrap();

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

    #[tokio::test]
    #[ignore = "requires a Redis server at redis://127.0.0.1:6379"]
    async fn dropping_the_last_subscription_unsubscribes_from_redis() {
        let transport = RedisTransport::builder()
            .url(URL)
            .build(|task| {
                spawn(task);
            })
            .await
            .unwrap();

        let first = transport
            .subscribe_raw("releases")
            .await
            .unwrap();
        let second = transport
            .subscribe_raw("releases")
            .await
            .unwrap();

        drop(first);
        sleep(Duration::from_millis(200)).await;

        assert_eq!(
            transport
                .subscriber_count("releases")
                .await
                .unwrap(),
            1,
        );

        drop(second);
        sleep(Duration::from_millis(200)).await;

        assert_eq!(
            transport
                .subscriber_count("releases")
                .await
                .unwrap(),
            0,
        );
    }

    #[tokio::test]
    #[ignore = "requires its own Redis server, and disconnects its subscribed clients"]
    async fn a_lost_connection_is_reported_and_the_subscription_continues() {
        let transport = RedisTransport::builder()
            .url(URL)
            .build(|task| {
                spawn(task);
            })
            .await
            .unwrap();
        let mut subscription = transport
            .subscribe_raw("reconnects")
            .await
            .unwrap();

        cmd("CLIENT")
            .arg("KILL")
            .arg("TYPE")
            .arg("pubsub")
            .query_async::<()>(
                &mut Client::open(URL)
                    .unwrap()
                    .get_multiplexed_async_connection()
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();

        assert!(
            matches!(
                subscription.next().await,
                Some(Err(Error::Interrupted))
            )
        );

        transport
            .publish_raw("reconnects", Bytes::from_static(b"after"))
            .await
            .unwrap();

        assert_eq!(subscription.next().await.unwrap().unwrap(), "after");
    }
}
