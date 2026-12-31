use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use async_broadcast::{InactiveReceiver, Receiver, RecvError, Sender, broadcast};
use bytes::Bytes;
use futures::{
    channel::mpsc::UnboundedSender,
    lock::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard},
    stream::{self, BoxStream, StreamExt},
};
use subway_core::Error;

#[derive(Clone)]
enum Event {
    Message(Bytes),
    Interrupted,
}

struct Channel {
    sender: Sender<Event>,
    receiver: InactiveReceiver<Event>,
    subscribers: usize,
    confirmed: bool,
}

impl Channel {
    pub fn new(capacity: usize) -> Self {
        let (mut sender, receiver) = broadcast(capacity);

        sender.set_overflow(true);

        Self {
            sender,
            receiver: receiver.deactivate(),
            subscribers: 0,
            confirmed: false,
        }
    }

    pub fn publish(&self, payload: Bytes) {
        let _ = self
            .sender
            .try_broadcast(Event::Message(payload));
    }

    pub fn confirm(&mut self) {
        if self.confirmed {
            let _ = self
                .sender
                .try_broadcast(Event::Interrupted);
        }

        self.confirmed = true;
    }

    pub fn subscribe(&mut self) -> Receiver<Event> {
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
    subscriptions: Weak<Subscriptions>,
    topic: String,
}

impl Registration {
    pub fn new(subscriptions: Weak<Subscriptions>, topic: String) -> Self {
        Self { subscriptions, topic }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(subscriptions) = self.subscriptions.upgrade() {
            subscriptions.unsubscribe(&self.topic);
        }
    }
}

pub struct Subscriptions {
    channels: Mutex<HashMap<String, Channel>>,
    capacity: usize,
    idle: UnboundedSender<String>,
    change: AsyncMutex<()>,
}

impl Subscriptions {
    pub fn new(capacity: usize, idle: UnboundedSender<String>) -> Self {
        Self {
            channels: Mutex::new(HashMap::new()),
            capacity,
            idle,
            change: AsyncMutex::new(()),
        }
    }

    fn unsubscribe(&self, topic: &str) {
        let mut channels = self.channels.lock().unwrap();

        if let Some(channel) = channels.get_mut(topic) {
            channel.unsubscribe();

            if channel.subscriber_count() == 0 {
                channels.remove(topic);

                let _ = self
                    .idle
                    .unbounded_send(topic.to_string());
            }
        }
    }

    pub async fn begin_change(&self) -> AsyncMutexGuard<'_, ()> {
        self.change.lock().await
    }

    pub fn publish(&self, topic: &str, payload: Bytes) {
        if let Some(channel) = self.channels.lock().unwrap().get(topic) {
            channel.publish(payload);
        }
    }

    pub fn confirm(&self, topic: String) {
        match self
            .channels
            .lock()
            .unwrap()
            .get_mut(&topic)
        {
            Some(channel) => channel.confirm(),
            None => {
                let _ = self.idle.unbounded_send(topic);
            }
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
                    Ok(Event::Message(payload)) => Some((Ok(payload), (receiver, registration))),
                    Ok(Event::Interrupted) => {
                        Some((Err(Error::interrupted()), (receiver, registration)))
                    }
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
    use futures::channel::mpsc::unbounded;

    use super::*;

    #[tokio::test]
    async fn a_second_confirmation_is_reported_in_order_and_does_not_end_the_stream() {
        let (idle, _topics) = unbounded();
        let subscriptions = Arc::new(Subscriptions::new(8, idle));
        let mut subscription = subscriptions.subscribe("topic");

        subscriptions.confirm("topic".to_string());
        subscriptions.publish("topic", Bytes::from("before"));
        subscriptions.confirm("topic".to_string());
        subscriptions.publish("topic", Bytes::from("after"));

        assert_eq!(
            subscription
                .next()
                .await
                .unwrap()
                .unwrap(),
            "before"
        );
        assert!(matches!(subscription.next().await, Some(Err(Error::Interrupted))));
        assert_eq!(
            subscription
                .next()
                .await
                .unwrap()
                .unwrap(),
            "after"
        );
    }

    #[tokio::test]
    async fn a_topic_becomes_idle_when_its_last_subscription_is_dropped() {
        let (idle, mut topics) = unbounded();
        let subscriptions = Arc::new(Subscriptions::new(8, idle));

        let first = subscriptions.subscribe("topic");
        let second = subscriptions.subscribe("topic");

        drop(first);

        assert!(topics.try_recv().is_err());

        drop(second);

        assert_eq!(topics.try_recv().unwrap(), "topic");
    }

    #[tokio::test]
    async fn confirming_a_topic_without_subscribers_makes_it_idle() {
        let (idle, mut topics) = unbounded();

        Subscriptions::new(8, idle).confirm("topic".to_string());

        assert_eq!(topics.try_recv().unwrap(), "topic");
    }
}
