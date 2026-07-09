use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

use crate::errors::Error;

/// Encodes typed messages into bytes and decodes bytes back into typed messages.
pub trait Codec {
    fn encode<M: Serialize>(value: &M) -> Result<Bytes, Error>;
    fn decode<M: DeserializeOwned>(bytes: &[u8]) -> Result<M, Error>;
}

/// A [`Codec`](crate::codec::Codec) that encodes and decodes messages as JSON.
#[cfg(feature = "json")]
pub struct Json;

#[cfg(feature = "json")]
impl Codec for Json {
    fn encode<M: Serialize>(value: &M) -> Result<Bytes, Error> {
        serde_json::to_vec(value)
            .map(Bytes::from)
            .map_err(|e| Error::serialization(e.to_string()))
    }

    fn decode<M: DeserializeOwned>(bytes: &[u8]) -> Result<M, Error> {
        serde_json::from_slice(bytes).map_err(|e| Error::serialization(e.to_string()))
    }
}
