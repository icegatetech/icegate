//! Error type for the console.

use axum::http::StatusCode;

/// Errors a console request or the startup sequence can end with.
#[derive(Debug, thiserror::Error)]
pub enum ConsoleError {
    /// The addressed table, snapshot, file, or topic does not exist.
    #[error("{what} not found")]
    NotFound {
        /// What was looked up, in the words the page shows.
        what: String,
    },

    /// The request names no valid thing: a required query parameter is missing or unparseable.
    #[error("bad request: {reason}")]
    BadRequest {
        /// What is wrong with the request, in the words the page shows.
        reason: String,
    },

    /// The Iceberg catalog could not be read.
    #[error("catalog error: {0}")]
    Catalog(#[from] iceberg::Error),

    /// The WAL queue could not be read.
    #[error("queue error: {0}")]
    Queue(#[from] icegate_queue::QueueError),

    /// A Parquet file or footer could not be read.
    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    /// A shared `icegate-common` read failed.
    #[error("common error: {0}")]
    Common(#[from] icegate_common::Error),

    /// Object storage could not be read.
    #[error("object store error: {0}")]
    ObjectStore(#[from] object_store::Error),

    /// A service's job state could not be reached, listed, read or decoded.
    #[error("job state error: {0}")]
    JobState(#[from] jobmanager::Error),

    /// The configuration is invalid.
    ///
    /// Every sub-config failure lands here, never in a read-failure variant: a bad config
    /// found at startup is not a storage outage, and must not report as one.
    #[error("configuration error: {0}")]
    Config(String),

    /// A local I/O failure, such as binding the listener.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// Reads did not finish within the time they were given and were abandoned: a screen's within
    /// the request timeout, or a service's job-state reads within the budget the screen gave them.
    #[error("the read did not finish within {} s; storage did not answer in time", after.as_secs())]
    TimedOut {
        /// The whole time the reads were given, never the part of it left when one of them
        /// started.
        after: std::time::Duration,
    },
}

impl ConsoleError {
    /// The HTTP status a handler reports this error with.
    ///
    /// A failed read is 502 and an abandoned one is 504: the console is a gateway over storage
    /// it does not own.
    #[must_use]
    pub const fn status(&self) -> StatusCode {
        match self {
            Self::NotFound { .. } => StatusCode::NOT_FOUND,
            Self::BadRequest { .. } => StatusCode::BAD_REQUEST,
            Self::Config(_) => StatusCode::INTERNAL_SERVER_ERROR,
            Self::Catalog(_)
            | Self::Queue(_)
            | Self::Parquet(_)
            | Self::Common(_)
            | Self::ObjectStore(_)
            | Self::JobState(_)
            | Self::Io(_) => StatusCode::BAD_GATEWAY,
            Self::TimedOut { .. } => StatusCode::GATEWAY_TIMEOUT,
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;

    use super::ConsoleError;

    #[test]
    fn status_maps_each_error_class() {
        let not_found = ConsoleError::NotFound {
            what: "table".to_string(),
        };
        let bad_request = ConsoleError::BadRequest {
            reason: "no job".to_string(),
        };
        let config = ConsoleError::Config("bad".to_string());
        let read = ConsoleError::Io(std::io::Error::other("disk"));
        let job_state = ConsoleError::JobState(jobmanager::Error::Other("bucket denied".to_string()));
        let timed_out = ConsoleError::TimedOut {
            after: std::time::Duration::from_secs(60),
        };

        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
        assert_eq!(bad_request.status(), StatusCode::BAD_REQUEST);
        assert_eq!(config.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(read.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(job_state.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(timed_out.status(), StatusCode::GATEWAY_TIMEOUT);
    }
}
