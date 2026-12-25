use crate::types::{RESPError, RedisValueRef};
use bytes::BytesMut;
use tokio_util::codec::Encoder;

// a struct to implement Encoder trait for, so tokio can use it
// deriving Default so we don't need to implement constructors for the struct
#[derive(Default)]
pub struct RespEncoder;

impl Encoder<RedisValueRef> for RespEncoder {
    type Error = RESPError;
    fn encode(&mut self, item: RedisValueRef, dst: &mut BytesMut) -> Result<(), Self::Error> {
        write_resp_value(item, dst);
        Ok(())
    }
}

fn write_resp_value(item: RedisValueRef, dst: &mut BytesMut) {
    match item {
        RedisValueRef::SimpleString(s) => {
            dst.extend_from_slice(b"+");
            dst.extend_from_slice(&s);
            dst.extend_from_slice(b"\r\n");
        }
        RedisValueRef::String(s) => {
            dst.extend_from_slice(b"$");
            dst.extend_from_slice(s.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            dst.extend_from_slice(&s);
            dst.extend_from_slice(b"\r\n");
        }
        RedisValueRef::Int(i) => {
            dst.extend_from_slice(b":");
            dst.extend_from_slice(i.to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
        }
        RedisValueRef::Array(arr) => {
            dst.extend_from_slice(b"*");
            dst.extend_from_slice(arr.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            for value in arr {
                write_resp_value(value, dst);
            }
        }
        RedisValueRef::Error(e) => {
            dst.extend_from_slice(b"-");
            dst.extend_from_slice(&e);
            dst.extend_from_slice(b"\r\n");
        }
        RedisValueRef::ErrorMsg(e) => {
            dst.extend_from_slice(b"-");
            dst.extend_from_slice(&e);
            dst.extend_from_slice(b"\r\n");
        }
        RedisValueRef::EmptyArray => {
            dst.extend_from_slice(b"*0\r\n");
        }
        RedisValueRef::NullArray => {
            dst.extend_from_slice(b"*-1\r\n");
        }
        RedisValueRef::NullBulkString => {
            dst.extend_from_slice(b"$-1\r\n");
        }
    }
}
