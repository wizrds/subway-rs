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
    _marker: PhantomData<fn() -> (M, C)>,
}

impl<M, C> Clone for Topic<M, C> {
    fn clone(&self) -> Self {
        Self {
            bus: self.bus.clone(),
            key: self.key.clone(),
            _marker: PhantomData,
        }
    }
}

impl<M, C> Topic<M, C> {
    pub(crate) fn new(bus: Bus, key: String) -> Self {
        Self {
            bus,
            key,
            _marker: PhantomData,
        }
    }
}

impl<M, C> Topic<M, C>
where
    M: Serialize,
    C: Codec,
{
    /// Publishes `message` to all current subscribers of this topic.
    pub async fn publish(&self, message: &M) -> Result<(), Error> {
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
            self.bus.transport().subscribe_raw(&self.key).await?,
        ))
    }
}

/// A stream yielding [`Result<M, Error>`] for each message published to a
/// [`Topic`](crate::topic::Topic).
pub struct Subscription<M, C = Json> {
    inner: BoxStream<'static, Bytes>,
    _marker: PhantomData<fn() -> (M, C)>,
}

impl<M, C> Subscription<M, C> {
    pub(crate) fn new(inner: BoxStream<'static, Bytes>) -> Self {
        Self {
            inner,
            _marker: PhantomData,
        }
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
            Poll::Ready(Some(bytes)) => Poll::Ready(Some(C::decode(&bytes))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
