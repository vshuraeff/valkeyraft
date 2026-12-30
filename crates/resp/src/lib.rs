//! valkeyraft-resp: RESP2/RESP3 request parser, reply frame scanner and encoders.
//! see docs/decisions.md. no async runtime dependency.

pub mod encode;
mod frame;
mod request;

pub use frame::{FrameScan, Scan, frame_len, parse_bulk, parse_int, split_array, split_push};
pub use request::{RequestParser, block, parse_request};

/// malformed input. Display carries valkey's "Protocol error: ..." texts; send it as `-ERR <display>`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    #[error("Protocol error: invalid multibulk length")]
    InvalidMultibulkLength,
    #[error("Protocol error: invalid bulk length")]
    InvalidBulkLength,
    #[error("Protocol error: invalid CRLF in request")]
    InvalidCrlf,
    #[error("Protocol error: unauthenticated multibulk length")]
    UnauthenticatedMultibulkLength,
    #[error("Protocol error: unauthenticated bulk length")]
    UnauthenticatedBulkLength,
    #[error("Protocol error: expected '$', got '{0}'")]
    ExpectedDollar(char),
    #[error("Protocol error: too big inline request")]
    TooBigInline,
    #[error("Protocol error: unbalanced quotes in request")]
    UnbalancedQuotes,
    #[error("Protocol error: embedded NUL byte in inline request")]
    InlineNul,
    #[error("Protocol error: too big mbulk count string")]
    TooBigMbulkCount,
    #[error("Protocol error: too big bulk count string")]
    TooBigBulkCount,
    #[error("Protocol error: invalid reply frame: {0}")]
    BadFrame(&'static str),
    #[error("Protocol error: not an array frame")]
    NotArray,
    #[error("Protocol error: bulk data not terminated by CRLF")]
    ExpectedCrlf,
}
