//! Error types for mssql-tiberius-bridge.
//!
//! All fallible operations in this crate return [`Result<T>`], which uses
//! the unified [`Error`] enum. Errors from the underlying `mssql-tds` driver
//! are wrapped in [`Error::Tds`].

use std::fmt;

pub use mssql_tds::error::{SqlErrorInfo, SqlInfoMessage, SqlServerDiagnostics};

/// Unified error type for all mssql-tiberius-bridge operations.
///
/// Wraps errors from the underlying `mssql-tds` driver alongside
/// facade-specific errors for column access and type conversion.
#[derive(Debug)]
pub enum Error {
    /// An error from the underlying mssql-tds TDS protocol driver.
    ///
    /// This includes connection failures, authentication errors,
    /// SQL syntax errors, and protocol-level issues.
    Tds(mssql_tds::error::Error),

    /// A column was requested by name but does not exist in the result set.
    ///
    /// Returned by [`Row::try_get()`](crate::Row::try_get) when the column
    /// name doesn't match any column in the row.
    ColumnNotFound(String),

    /// A column was requested by index but the index exceeds the column count.
    ///
    /// Returned by [`Row::try_get()`](crate::Row::try_get) when the numeric
    /// index is out of bounds.
    ColumnIndexOutOfBounds {
        /// The requested column index.
        index: usize,
        /// The actual number of columns in the row.
        count: usize,
    },

    /// A type conversion failed when extracting a column value.
    Conversion(String),

    /// A row cannot be encoded for a compatibility bulk upload.
    BulkInput(String),

    /// A connection pool error occurred.
    Pool(String),

    /// A prepared statement belongs to another client or a reset session.
    ///
    /// Prepare a new statement on the current client before using it.
    InvalidPreparedStatement,
}

impl Error {
    /// Borrow the original structured SQL Server diagnostics without parsing text.
    ///
    /// Login errors may contain informational messages as well as errors.
    /// For statement errors, read [`Client::take_info_messages`](crate::Client::take_info_messages)
    /// before issuing another command: mssql-tds retains those messages on the client.
    pub fn sql_server_diagnostics(&self) -> Option<&SqlServerDiagnostics> {
        match self {
            Self::Tds(mssql_tds::error::Error::SqlServerError { diagnostics }) => Some(diagnostics),
            _ => None,
        }
    }

    /// All server errors in wire order, with number, class, state and location.
    ///
    /// Non-server errors return an empty slice.
    pub fn sql_errors(&self) -> &[SqlErrorInfo] {
        self.sql_server_diagnostics()
            .map_or(&[], |diagnostics| diagnostics.errors.as_slice())
    }

    /// The first server error number, if this is a SQL Server error.
    ///
    /// Use [`Self::sql_errors`] when classifying a batch with multiple errors.
    /// This does not classify transport errors or imply that a write can be retried.
    pub fn code(&self) -> Option<u32> {
        self.sql_errors().first().map(|error| error.number)
    }

    /// Whether any server error reports a duplicate unique key (2627 or 2601).
    pub fn is_unique_violation(&self) -> bool {
        self.sql_errors()
            .iter()
            .any(|error| matches!(error.number, 2627 | 2601))
    }

    /// Whether any server error reports a deadlock victim (1205).
    pub fn is_deadlock(&self) -> bool {
        self.sql_errors().iter().any(|error| error.number == 1205)
    }

    /// Whether any server error reports a SQL Server lock timeout (1222).
    ///
    /// This is distinct from a client-side request or cancellation timeout.
    pub fn is_lock_timeout(&self) -> bool {
        self.sql_errors().iter().any(|error| error.number == 1222)
    }

    /// Whether this error indicates an unusable connection.
    ///
    /// Decode-limit and transport/protocol failures, unsuccessful recovery/reset,
    /// and server severity 20 or higher require discarding the client. A settled request
    /// timeout or cancellation alone does not establish that the connection died.
    /// A `false` result is not proof of health: always consult
    /// [`Client::is_connection_dead`](crate::Client::is_connection_dead), which
    /// also records interrupted I/O and failed cleanup.
    pub fn is_connection_dead(&self) -> bool {
        use mssql_tds::error::{BulkCopyError, Error as NativeError};

        match self {
            Self::Tds(
                NativeError::Io(_)
                | NativeError::ConnectionError(_)
                | NativeError::ConnectionClosed(_)
                | NativeError::ProtocolError(_)
                | NativeError::DecodeLimitExceeded { .. }
                | NativeError::TlsError(_)
                | NativeError::TlsHandshakeError { .. }
                | NativeError::SessionRecoveryFailed { .. }
                | NativeError::ReconnectionValidationFailed(_)
                | NativeError::ConnectionResetNotAcknowledged
                | NativeError::BulkCopyError(BulkCopyError::ConnectionBroken(_)),
            ) => true,
            Self::Tds(NativeError::BulkCopyError(BulkCopyError::AttentionTimeout(error))) => {
                error.connection_broken
            }
            _ => self.sql_errors().iter().any(|error| error.class >= 20),
        }
    }

    /// Whether this error identifies a potentially temporary condition.
    ///
    /// Recognizes deadlocks, lock timeouts, known service/resource availability
    /// errors, and selected lost/unavailable transport conditions. Authentication,
    /// TLS configuration, syntax, validation, cancellation, and request timeouts
    /// are not presumed transient.
    ///
    /// **This is not permission to retry a write.** Establish transaction and
    /// connection state first; a lost response can conceal a committed write.
    /// Retry only when the operation is safe to repeat and its deadline permits it.
    pub fn is_transient(&self) -> bool {
        use mssql_tds::error::Error as NativeError;
        use std::io::ErrorKind;

        match self {
            Self::Tds(NativeError::Io(error)) => matches!(
                error.kind(),
                ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::NotConnected
                    | ErrorKind::BrokenPipe
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::TimedOut
                    | ErrorKind::Interrupted
                    | ErrorKind::WouldBlock
            ),
            Self::Tds(NativeError::ConnectionClosed(_)) => true,
            _ => self.sql_errors().iter().any(|error| {
                matches!(
                    error.number,
                    233 | 1205
                        | 1222
                        | 4221
                        | 10928
                        | 10929
                        | 40143
                        | 40197
                        | 40501
                        | 40540
                        | 40613
                        | 42108
                        | 42109
                        | 49918
                        | 49919
                        | 49920
                )
            }),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Tds(e) => write!(f, "TDS error: {e}"),
            Error::ColumnNotFound(name) => write!(f, "Column not found: {name}"),
            Error::ColumnIndexOutOfBounds { index, count } => {
                write!(f, "Column index {index} out of bounds (count: {count})")
            }
            Error::Conversion(msg) => write!(f, "Conversion error: {msg}"),
            Error::BulkInput(msg) => write!(f, "BULK UPLOAD input failure: {msg}"),
            Error::Pool(msg) => write!(f, "Pool error: {msg}"),
            Error::InvalidPreparedStatement => {
                write!(
                    f,
                    "Prepared statement belongs to a different or reset client session"
                )
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Tds(e) => Some(e),
            _ => None,
        }
    }
}

impl From<mssql_tds::error::Error> for Error {
    fn from(e: mssql_tds::error::Error) -> Self {
        Error::Tds(e)
    }
}

/// Result type alias using [`Error`] for all mssql-tiberius-bridge operations.
pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    #[test]
    fn decode_limit_errors_preserve_details_and_are_fatal_not_transient() {
        use crate::{DecodeLimitKind, TdsError};

        for kind in [DecodeLimitKind::Response, DecodeLimitKind::Column] {
            let error = Error::from(TdsError::DecodeLimitExceeded {
                kind,
                limit: 2_162_688,
                attempted: 2_162_689,
            });
            assert!(error.is_connection_dead());
            assert!(!error.is_transient());
            assert_eq!(error.code(), None);
            assert!(error.sql_errors().is_empty());
            assert!(matches!(
                error.source().and_then(|source| source.downcast_ref::<TdsError>()),
                Some(TdsError::DecodeLimitExceeded {
                    kind: actual_kind,
                    limit: 2_162_688,
                    attempted: 2_162_689,
                }) if *actual_kind == kind
            ));
        }
    }

    fn server_error(number: u32, class: i32) -> SqlErrorInfo {
        SqlErrorInfo {
            message: "message text is not used for classification".into(),
            number,
            class,
            state: 1,
            server_name: None,
            proc_name: None,
            line_number: None,
        }
    }

    #[test]
    fn predicates_inspect_every_sql_error_by_number() {
        for (number, unique, deadlock, lock_timeout, transient) in [
            (2627, true, false, false, false),
            (2601, true, false, false, false),
            (1205, false, true, false, true),
            (1222, false, false, true, true),
            (40501, false, false, false, true),
            (18456, false, false, false, false),
            (4060, false, false, false, false),
            (102, false, false, false, false),
        ] {
            let error = Error::from(mssql_tds::error::Error::from_sql_errors(vec![
                server_error(3621, 10),
                server_error(number, 16),
            ]));
            assert_eq!(error.code(), Some(3621));
            assert_eq!(error.is_unique_violation(), unique, "{number}");
            assert_eq!(error.is_deadlock(), deadlock, "{number}");
            assert_eq!(error.is_lock_timeout(), lock_timeout, "{number}");
            assert_eq!(error.is_transient(), transient, "{number}");
            assert!(!error.is_connection_dead(), "{number}");
        }
        let error = Error::from(mssql_tds::error::Error::from_sql_errors(vec![
            server_error(3621, 10),
            server_error(50000, 20),
        ]));
        assert!(error.is_connection_dead());
        assert!(!error.is_transient());
    }

    #[test]
    fn transport_classification_does_not_imply_write_retry_safety() {
        use mssql_tds::error::{
            BulkCopyAttentionTimeoutError, BulkCopyError, Error as NativeError, TimeoutErrorType,
        };
        use std::io::{Error as IoError, ErrorKind};

        for (native, dead, transient) in [
            (NativeError::ConnectionClosed("closed".into()), true, true),
            (
                NativeError::Io(IoError::from(ErrorKind::ConnectionReset)),
                true,
                true,
            ),
            (
                NativeError::Io(IoError::from(ErrorKind::PermissionDenied)),
                true,
                false,
            ),
            (NativeError::ProtocolError("bad frame".into()), true, false),
            (NativeError::ConnectionResetNotAcknowledged, true, false),
            (
                NativeError::BulkCopyError(BulkCopyError::AttentionTimeout(
                    BulkCopyAttentionTimeoutError::new(true),
                )),
                true,
                false,
            ),
            (
                NativeError::BulkCopyError(BulkCopyError::AttentionTimeout(
                    BulkCopyAttentionTimeoutError::new(false),
                )),
                false,
                false,
            ),
            (
                NativeError::TimeoutError(TimeoutErrorType::String("request".into())),
                false,
                false,
            ),
            (
                NativeError::OperationCancelledError("settled".into()),
                false,
                false,
            ),
            (
                NativeError::UsageError("deadlock 1205".into()),
                false,
                false,
            ),
            (NativeError::CertificateExpired, false, false),
        ] {
            let error = Error::from(native);
            assert_eq!(error.is_connection_dead(), dead, "{error}");
            assert_eq!(error.is_transient(), transient, "{error}");
            assert!(!error.is_unique_violation());
            assert!(!error.is_deadlock());
            assert!(!error.is_lock_timeout());
        }
    }

    #[test]
    fn structured_errors_preserve_all_server_fields_and_order() {
        let first = SqlErrorInfo {
            message: "duplicate key".into(),
            state: 7,
            class: 14,
            number: 2627,
            server_name: Some("server".into()),
            proc_name: Some("insert_item".into()),
            line_number: Some(12),
        };
        let second = SqlErrorInfo {
            message: "statement terminated".into(),
            number: 3621,
            ..first.clone()
        };
        let info = SqlInfoMessage {
            message: "login context".into(),
            state: 1,
            class: 0,
            number: 5701,
            server_name: Some("server".into()),
            proc_name: None,
            line_number: None,
        };
        let error = Error::from(mssql_tds::error::Error::from_sql_diagnostics(
            SqlServerDiagnostics::new(vec![first, second], vec![info.clone()]),
        ));
        assert_eq!(error.code(), Some(2627));
        assert_eq!(
            error
                .sql_errors()
                .iter()
                .map(|e| e.number)
                .collect::<Vec<_>>(),
            [2627, 3621]
        );
        let first = error.sql_errors().first().expect("first SQL error");
        assert_eq!(first.message, "duplicate key");
        assert_eq!(first.state, 7);
        assert_eq!(first.class, 14);
        assert_eq!(first.server_name.as_deref(), Some("server"));
        assert_eq!(first.proc_name.as_deref(), Some("insert_item"));
        assert_eq!(first.line_number, Some(12));
        assert_eq!(
            error
                .sql_server_diagnostics()
                .expect("server diagnostics")
                .info_messages,
            [info]
        );
    }

    #[test]
    fn tds_errors_retain_the_original_source() {
        let original = mssql_tds::error::Error::UsageError("invalid parameter".into());
        let original_message = original.to_string();
        let error = Error::from(original);
        assert_eq!(error.code(), None);
        assert!(error.sql_errors().is_empty());
        assert!(error.sql_server_diagnostics().is_none());
        assert!(!error.is_unique_violation());
        assert!(!error.is_deadlock());
        assert!(!error.is_lock_timeout());
        assert!(!error.is_connection_dead());
        assert!(!error.is_transient());
        assert_eq!(error.to_string(), format!("TDS error: {original_message}"));
        let source = error.source().expect("TDS error should retain its source");
        assert_eq!(source.to_string(), original_message);
        assert!(matches!(
            source.downcast_ref::<mssql_tds::error::Error>(),
            Some(mssql_tds::error::Error::UsageError(message)) if message == "invalid parameter"
        ));
    }

    #[test]
    fn facade_errors_preserve_context_without_a_source() {
        let cases = [
            (
                Error::ColumnNotFound("missing".into()),
                "Column not found: missing",
            ),
            (
                Error::ColumnIndexOutOfBounds { index: 3, count: 2 },
                "Column index 3 out of bounds (count: 2)",
            ),
            (
                Error::Conversion("invalid date".into()),
                "Conversion error: invalid date",
            ),
            (
                Error::BulkInput("wrong column count".into()),
                "BULK UPLOAD input failure: wrong column count",
            ),
            (Error::Pool("closed".into()), "Pool error: closed"),
            (
                Error::InvalidPreparedStatement,
                "Prepared statement belongs to a different or reset client session",
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
            assert!(error.source().is_none());
            assert_eq!(error.code(), None);
            assert!(error.sql_errors().is_empty());
            assert!(error.sql_server_diagnostics().is_none());
        }
    }
}
