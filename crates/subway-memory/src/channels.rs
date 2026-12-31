use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use async_broadcast::{InactiveReceiver, Receiver, RecvError, Sender, broadcast};
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use subway_core::Error;

struct Channel {
    sender: Sender<Bytes>,
    receiver: InactiveReceiver<Bytes>,
    subscribers: usize,
}

impl Channel {
    pub fn new(capacity: usize) -> Self {
        let (mut sender, receiver) = broadcast(capacity);

        sender.set_overflow(true);

        Self {
            sender,
            receiver: receiver.deactivate(),
            subscribers: 0,
        }
    }

    pub fn publish(&self, payload: Bytes) {
        let _ = self.sender.try_broadcast(payload);
    }

    pub fn subscribe(&mut self) -> Receiver<Bytes> {
        self.subscribers += 1;

        self.receiver.activate_cloned()
    }

    pub fn unsubscribe(&mut self) {
        self.subscribers -= 1;
    }

    pub fn subscriber_count(&self) -> usize {
        self.subscribers
    }
}

struct Registration {
    channels: Weak<Channels>,
    topic: String,
}

impl Registration {
    pub fn new(channels: Weak<Channels>, topic: String) -> Self {
        Self { channels, topic }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(channels) = self.channels.upgrade() {
            channels.unsubscribe(&self.topic);
        }
    }
}

pub struct Channels {
    channels: Mutex<HashMap<String, Channel>>,
    capacity: usize,
}

impl Channels {
    pub fn new(capacity: usize) -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    fn unsubscribe(&self, topic: &str) {
        let mut channels = self.channels.lock().unwrap();

        if let Some(channel) = channels.get_mut(topic) {
            channel.unsubscribe();

            if channel.subscriber_count() == 0 {
                channels.remove(topic);
            }
        }
    }

    pub fn publish(&self, topic: &str, payload: Bytes) {
        if let Some(channel) = self.channels.lock().unwrap().get(topic) {
            channel.publish(payload);
        }
    }

    pub fn subscribe(self: &Arc<Self>, topic: &str) -> BoxStream<'static, Result<Bytes, Error>> {
        stream::unfold(
            (
                self.channels
                    .lock()
                    .unwrap()
                    .entry(topic.to_string())
                    .or_insert_with(|| Channel::new(self.capacity))
                    .subscribe(),
                Registration::new(Arc::downgrade(self), topic.to_string()),
            ),
            |(mut receiver, registration)| async move {
                match receiver.recv_direct().await {
                    Ok(payload) => Some((Ok(payload), (receiver, registration))),
                    Err(RecvError::Overflowed(skipped)) => {
                        Some((Err(Error::lagged(skipped)), (receiver, registration)))
                    }
                    Err(RecvError::Closed) => None,
                }
            },
        )
        .boxed()
    }

    pub fn subscriber_count(&self, topic: &str) -> usize {
        self.channels
            .lock()
            .unwrap()
            .get(topic)
            .map_or(0, Channel::subscriber_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_slow_subscriber_is_told_how_much_it_missed_and_continues() {
        let channels = Arc::new(Channels::new(2));
        let mut subscription = channels.subscribe("topic");

        for payload in ["1", "2", "3", "4", "5"] {
            channels.publish("topic", Bytes::from(payload));
        }

        assert!(matches!(subscription.next().await, Some(Err(Error::Lagged(3)))));
        assert_eq!(
            subscription
                .next()
                .await
                .unwrap()
                .unwrap(),
            "4"
        );
        assert_eq!(
            subscription
                .next()
                .await
                .unwrap()
                .unwrap(),
            "5"
        );
    }

    #[tokio::test]
    async fn a_topic_is_released_when_its_last_subscription_is_dropped() {
        let channels = Arc::new(Channels::new(8));

        let first = channels.subscribe("topic");
        let second = channels.subscribe("topic");

        drop(first);

        assert_eq!(channels.subscriber_count("topic"), 1);

        drop(second);

        assert!(
            channels
                .channels
                .lock()
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn dropping_the_channels_ends_open_subscriptions() {
        let channels = Arc::new(Channels::new(8));
        let mut subscription = channels.subscribe("topic");

        drop(channels);

        assert!(subscription.next().await.is_none());
    }
}
