/// The error type returned by all subway operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A failure to establish or use a connection.
    #[error("connection error: {message}")]
    Connection {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    /// An underlying I/O error.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// A failure to serialize or deserialize data.
    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("subscriber lagged behind and skipped {0} messages")]
    Lagged(u64),

    #[error("subscription was interrupted and may have missed messages")]
    Interrupted,

    /// An unexpected error with no more specific category.
    #[error("unexpected error: {message}")]
    Unexpected {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
}

impl Error {
    /// Creates an [`Error::Connection`](crate::errors::Error::Connection) with the given message.
    pub fn connection(message: impl Into<String>) -> Self {
        Self::Connection {
            message: message.into(),
            source: None,
        }
    }

    /// Creates an [`Error::Connection`](crate::errors::Error::Connection) with the given message and source error.
    pub fn sourced_connection(
        message: impl Into<String>,
        source: Option<impl Into<Box<dyn std::error::Error + Send + Sync>>>,
    ) -> Self {
        Self::Connection {
            message: message.into(),
            source: source.map(Into::into),
        }
    }

    /// Creates an [`Error::Io`](crate::errors::Error::Io) from the given I/O error.
    pub fn io(error: std::io::Error) -> Self {
        Self::Io(error)
    }

    /// Creates an [`Error::Serialization`](crate::errors::Error::Serialization) with the given message.
    pub fn serialization(message: impl Into<String>) -> Self {
        Self::Serialization(message.into())
    }

    pub fn lagged(skipped: u64) -> Self {
        Self::Lagged(skipped)
    }

    pub fn interrupted() -> Self {
        Self::Interrupted
    }

    /// Creates an [`Error::Unexpected`](crate::errors::Error::Unexpected) with the given message.
    pub fn unexpected(message: impl Into<String>) -> Self {
        Self::Unexpected {
            message: message.into(),
            source: None,
        }
    }

    /// Creates an [`Error::Unexpected`](crate::errors::Error::Unexpected) with the given message and source error.
    pub fn sourced_unexpected(
        message: impl Into<String>,
        source: Option<impl Into<Box<dyn std::error::Error + Send + Sync>>>,
    ) -> Self {
        Self::Unexpected {
            message: message.into(),
            source: source.map(Into::into),
        }
    }
}
