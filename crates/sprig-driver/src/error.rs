//! The driver's errors.

use sprig_proto_native::ProtocolError;
use sprig_proto_native::messages;

/// An error the server sent: a failed statement, a refused login, or the
/// reason it closed the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
    /// MySQL's number where one exists, else SprigDB's (`ER_SPRIG_*`).
    pub code: u32,
    /// The error's name (`ER_DUP_ENTRY`, `ER_SPRIG_SESSION_MOVED`).
    pub name: String,
    /// The SQLSTATE.
    pub sqlstate: String,
    /// The message.
    pub message: String,
    /// Whether running the same request again may succeed.
    pub retryable: bool,
    /// How long to wait before a retry, in milliseconds (0: no advice).
    pub retry_after_ms: u32,
    /// For 39110 and 39502: the native address of the node leading the
    /// tenant's unit, when the server knows it.
    pub leader: String,
}

impl From<messages::Error> for ServerError {
    fn from(e: messages::Error) -> Self {
        Self {
            code: e.code,
            name: e.name,
            sqlstate: e.sqlstate,
            message: e.message,
            retryable: e.retryable,
            retry_after_ms: e.retry_after_ms,
            leader: e.leader,
        }
    }
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({}): {}", self.code, self.name, self.message)
    }
}

/// What can go wrong.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The server refused the request or the login.
    #[error("server error {0}")]
    Server(ServerError),
    /// The connection is closed: by `Goaway` (its reason, when the server
    /// gave one), by the server going away, or by [`crate::Connection::close`].
    #[error("the connection is closed{}", .0.as_ref().map(|e| format!(": {e}")).unwrap_or_default())]
    Closed(Option<ServerError>),
    /// The channel's session ended (killed, or its tenant moved), so
    /// requests on it fail; open another session.
    #[error("the session ended: {0}")]
    SessionEnded(ServerError),
    /// The server sent something this driver doesn't understand.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// The configuration can't be used.
    #[error("configuration: {0}")]
    Config(String),
    /// A network error.
    #[error("network: {0}")]
    Io(#[from] std::io::Error),
    /// TLS failed.
    #[error("tls: {0}")]
    Tls(String),
    /// No answer within the configured time.
    #[error("timed out: {0}")]
    Timeout(&'static str),
}

impl From<ProtocolError> for Error {
    fn from(e: ProtocolError) -> Self {
        Self::Protocol(e.to_string())
    }
}

impl Error {
    /// The server's error number, if the server sent one.
    #[must_use]
    pub fn code(&self) -> Option<u32> {
        match self {
            Self::Server(e) | Self::SessionEnded(e) | Self::Closed(Some(e)) => Some(e.code),
            _ => None,
        }
    }

    /// Whether the same request may succeed on a retry: the server said
    /// so, or the connection broke (reconnect first).
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Server(e) | Self::SessionEnded(e) => e.retryable,
            Self::Closed(e) => e.as_ref().is_none_or(|e| e.retryable),
            Self::Io(_) | Self::Timeout(_) => true,
            Self::Protocol(_) | Self::Config(_) | Self::Tls(_) => false,
        }
    }
}

/// The driver's results.
pub type Result<T> = std::result::Result<T, Error>;
