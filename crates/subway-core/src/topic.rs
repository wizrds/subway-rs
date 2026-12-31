use std::{
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

use bytes::Bytes;
use futures::{Stream, stream::BoxStream};
use serde::{Serialize, de::DeserializeOwned};

#[cfg(feature = "json")]
use crate::codec::Json;
use crate::{bus::Bus, codec::Codec, errors::Error};

/// A handle for publishing and subscribing to a topic identified by `key`,
/// typed to carry messages of `M` encoded with codec `C`.
pub struct Topic<M, C = Json> {
    bus: Bus,
    key: String,
    when_subscribed: bool,
    _marker: PhantomData<fn() -> (M, C)>,
}

impl<M, C> Clone for Topic<M, C> {
    fn clone(&self) -> Self {
        Self {
            bus: self.bus.clone(),
            key: self.key.clone(),
            when_subscribed: self.when_subscribed,
            _marker: PhantomData,
        }
    }
}

impl<M, C> Topic<M, C> {
    pub(crate) fn new(bus: Bus, key: String) -> Self {
        Self {
            bus,
            key,
            when_subscribed: false,
            _marker: PhantomData,
        }
    }

    pub fn when_subscribed(mut self) -> Self {
        self.when_subscribed = true;
        self
    }

    pub async fn subscriber_count(&self) -> Result<usize, Error> {
        self.bus
            .transport()
            .subscriber_count(&self.key)
            .await
    }
}

impl<M, C> Topic<M, C>
where
    M: Serialize,
    C: Codec,
{
    /// Publishes `message` to all current subscribers of this topic.
    pub async fn publish(&self, message: &M) -> Result<(), Error> {
        if self.when_subscribed && self.subscriber_count().await? == 0 {
            return Ok(());
        }

        self.bus
            .transport()
            .publish_raw(&self.key, C::encode(message)?)
            .await
    }
}

impl<M, C> Topic<M, C>
where
    M: DeserializeOwned + Send + 'static,
    C: Codec,
{
    /// Subscribes to this topic, returning a [`Subscription`](crate::topic::Subscription).
    pub async fn subscribe(&self) -> Result<Subscription<M, C>, Error> {
        Ok(Subscription::new(
            self.bus
                .transport()
                .subscribe_raw(&self.key)
                .await?,
        ))
    }
}

/// A stream yielding [`Result<M, Error>`] for each message published to a
/// [`Topic`](crate::topic::Topic).
pub struct Subscription<M, C = Json> {
    inner: BoxStream<'static, Result<Bytes, Error>>,
    _marker: PhantomData<fn() -> (M, C)>,
}

impl<M, C> Subscription<M, C> {
    pub(crate) fn new(inner: BoxStream<'static, Result<Bytes, Error>>) -> Self {
        Self { inner, _marker: PhantomData }
    }
}

impl<M, C> Stream for Subscription<M, C>
where
    M: DeserializeOwned + Send + 'static,
    C: Codec,
{
    type Item = Result<M, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Some(C::decode(&bytes))),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
