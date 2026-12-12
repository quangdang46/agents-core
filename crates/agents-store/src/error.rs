//! Error type for `agents-store`.

use agents_kernel_store::queue_store::QueueStoreError;
use agents_kernel_store::timeline_backend::TimelineError;

#[derive(Debug)]
pub enum StoreError {
    Timeline(TimelineError),
    Queue(QueueStoreError),
    Io(std::io::Error),
    Json(serde_json::Error),
    Message(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Timeline(e) => write!(f, "timeline store error: {e}"),
            StoreError::Queue(e) => write!(f, "queue store error: {e}"),
            StoreError::Io(e) => write!(f, "store io error: {e}"),
            StoreError::Json(e) => write!(f, "store json error: {e}"),
            StoreError::Message(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Timeline(e) => Some(e),
            StoreError::Queue(e) => Some(e),
            StoreError::Io(e) => Some(e),
            StoreError::Json(e) => Some(e),
            StoreError::Message(_) => None,
        }
    }
}

impl From<TimelineError> for StoreError {
    fn from(e: TimelineError) -> Self {
        StoreError::Timeline(e)
    }
}

impl From<QueueStoreError> for StoreError {
    fn from(e: QueueStoreError) -> Self {
        StoreError::Queue(e)
    }
}

impl From<std::io::Error> for StoreError {
    fn from(e: std::io::Error) -> Self {
        StoreError::Io(e)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(e: serde_json::Error) -> Self {
        StoreError::Json(e)
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        StoreError::Message(format!("sqlite error: {e}"))
    }
}
