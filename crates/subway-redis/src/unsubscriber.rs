use std::{sync::Weak, time::Duration};

use futures::{StreamExt, channel::mpsc::UnboundedReceiver};
use futures_timeout::TimeoutFutureExt;
use redis::aio::ConnectionManager;

use crate::subscriptions::Subscriptions;

pub struct Unsubscriber {
    connection: ConnectionManager,
    subscriptions: Weak<Subscriptions>,
    timeout: Duration,
    idle: UnboundedReceiver<String>,
}

impl Unsubscriber {
    pub fn new(
        connection: ConnectionManager,
        subscriptions: Weak<Subscriptions>,
        timeout: Duration,
        idle: UnboundedReceiver<String>,
    ) -> Self {
        Self {
            connection,
            subscriptions,
            timeout,
            idle,
        }
    }

    pub async fn run(mut self) {
        while let Some(topic) = self.idle.next().await {
            let Some(subscriptions) = self.subscriptions.upgrade() else {
                return;
            };

            let _change = subscriptions.begin_change().await;

            if subscriptions.subscriber_count(&topic) == 0 {
                let _ = self
                    .connection
                    .unsubscribe(topic.as_str())
                    .timeout(self.timeout)
                    .await;
            }
        }
    }
}
