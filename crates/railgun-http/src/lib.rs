//! HTTP/1.1 message-head parsing and serialisation over `&[u8]`.
//!
//! This crate performs no I/O and depends on nothing that does. Parsed heads
//! store [`Span`] offsets rather than borrowed slices, because the proxy's
//! owned-buffer I/O moves the buffer into every read: a parsed head must not
//! hold a borrow of it across an await.
#![forbid(unsafe_code)]

pub mod chunked;
mod fields;
pub mod request;
pub mod response;
pub mod serialize;

pub use chunked::ChunkScanner;
pub use request::{RequestHead, parse_request, strip_port};
pub use response::{ResponseHead, parse_response};
pub use serialize::{
    append_error_response, append_request_head, append_response_head,
    append_response_head_dechunked, is_hop_by_hop,
};

/// Maximum header fields in one message head. More is rejected with 431.
pub const MAX_HEADERS: usize = 64;

/// A byte range into the buffer a head was parsed from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Span {
    pub start: u32,
    pub end: u32,
}

impl Span {
    pub fn get<'b>(&self, buf: &'b [u8]) -> &'b [u8] {
        &buf[self.start as usize..self.end as usize]
    }

    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    /// Span of `part`, which must be a sub-slice of `buf`.
    pub(crate) fn of(buf: &[u8], part: &[u8]) -> Span {
        let start = part.as_ptr() as usize - buf.as_ptr() as usize;
        Span {
            start: start as u32,
            end: (start + part.len()) as u32,
        }
    }
}

/// One header field, as spans into the head buffer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Header {
    pub name: Span,
    pub value: Span,
}

/// How a message body is delimited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyFraming {
    None,
    Length(u64),
    Chunked,
    UntilClose,
}

/// Why a message head was rejected.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum HeadError {
    BadRequestLine,
    BadStatusLine,
    BadVersion,
    BadHeaderName,
    BadHeaderValue,
    ObsFold,
    BareCr,
    BareLf,
    TooManyHeaders,
    HeadTooLarge,
    BadContentLength,
    ConflictingContentLength,
    UnsupportedTransferEncoding,
    LengthAndTransferEncoding,
    MissingHost,
    DuplicateHost,
    BadChunkSize,
    ChunkTooLarge,
    TrailerTooLarge,
}

impl HeadError {
    /// The status a proxy answers a client with for this error.
    pub fn status(&self) -> u16 {
        match self {
            HeadError::BadVersion => 505,
            HeadError::TooManyHeaders | HeadError::HeadTooLarge => 431,
            HeadError::UnsupportedTransferEncoding => 501,
            HeadError::BadStatusLine => 502,
            _ => 400,
        }
    }
}
