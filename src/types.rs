use bytes::{Bytes, BytesMut};
use std::io;

// (slice start idx, slice end idx )
pub struct BufSplit(pub usize, pub usize);

impl BufSplit {
    #[inline]
    fn as_slice<'a>(&self, buf: &'a BytesMut) -> &'a [u8] {
        &buf[self.0..self.1]
    }

    #[inline]
    fn as_bytes(&self, bytes: &Bytes) -> Bytes {
        bytes.slice(self.0..self.1)
    }
}

// equivalent to RedisValueRef to use intermediatly instead as Bytes are expensive to use
pub enum RedisBufSplit {
    String(BufSplit),
    Error(BufSplit),
    Int(i64),
    Array(Vec<RedisBufSplit>),
    NullArray,
    NullBulkString,
}

impl RedisBufSplit {
    pub fn redis_value(self, buf: &Bytes) -> RedisValueRef {
        match self {
            RedisBufSplit::String(bfs) => RedisValueRef::String(bfs.as_bytes(buf)),
            RedisBufSplit::Int(i) => RedisValueRef::Int(i),
            RedisBufSplit::Error(err) => RedisValueRef::Error(err.as_bytes(buf)),
            RedisBufSplit::Array(arr) => {
                RedisValueRef::Array(arr.into_iter().map(|e| e.redis_value(buf)).collect())
            }
            RedisBufSplit::NullArray => RedisValueRef::NullArray,
            RedisBufSplit::NullBulkString => RedisValueRef::NullBulkString,
        }
    }
}

// the type for values flowing through the system
#[derive(Eq, Hash, PartialEq, Clone)]
pub enum RedisValueRef {
    String(Bytes),
    SimpleString(Bytes),
    Error(Bytes),
    Int(i64),
    Array(Vec<RedisValueRef>),
    NullArray,
    NullBulkString,
    EmptyArray,
    ErrorMsg(Vec<u8>),
}

#[derive(Debug)]
pub enum RESPError {
    UnexpectedEnd,
    UnknownStartingByte,
    IOError(std::io::Error),
    IntParseFailure,
    BadBulkStringSize(i64),
    BadArraySize(i64),
    Io(io::Error),
}

impl From<io::Error> for RESPError {
    fn from(err: io::Error) -> Self {
        RESPError::Io(err)
    }
}

pub type RedisResult = Result<Option<(usize, RedisBufSplit)>, RESPError>;
