use std::sync::Weak;

use bytes::Bytes;
use redis::{
    Msg, PushInfo, PushKind,
    aio::{AsyncPushSender, SendError},
    from_redis_value,
};

use crate::subscriptions::Subscriptions;

pub struct PushReceiver {
    subscriptions: Weak<Subscriptions>,
}

impl PushReceiver {
    pub fn new(subscriptions: Weak<Subscriptions>) -> Self {
        Self { subscriptions }
    }
}

impl AsyncPushSender for PushReceiver {
    fn send(&self, push: PushInfo) -> Result<(), SendError> {
        let subscriptions = self
            .subscriptions
            .upgrade()
            .ok_or(SendError)?;

        match push.kind {
            PushKind::Message => {
                if let Some(message) = Msg::from_push_info(push) {
                    subscriptions.publish(
                        message.get_channel_name(),
                        Bytes::copy_from_slice(message.get_payload_bytes()),
                    );
                }
            }
            PushKind::Subscribe => {
                if let Some(Ok(topic)) = push
                    .data
                    .into_iter()
                    .next()
                    .map(from_redis_value::<String>)
                {
                    subscriptions.confirm(topic);
                }
            }
            _ => {}
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::{StreamExt, channel::mpsc::unbounded};
    use redis::Value;

    use super::*;

    #[tokio::test]
    async fn a_pushed_message_reaches_the_subscribers_of_its_topic() {
        let (idle, _topics) = unbounded();
        let subscriptions = Arc::new(Subscriptions::new(8, idle));
        let mut subscription = subscriptions.subscribe("topic");

        PushReceiver::new(Arc::downgrade(&subscriptions))
            .send(PushInfo {
                kind: PushKind::Message,
                data: vec![
                    Value::BulkString(b"topic".to_vec()),
                    Value::BulkString(b"hello".to_vec()),
                ],
            })
            .unwrap();

        assert_eq!(
            subscription
                .next()
                .await
                .unwrap()
                .unwrap(),
            "hello"
        );
    }
}
