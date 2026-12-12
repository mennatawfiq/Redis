// for more understanding, refer to https://dpbriggs.ca/blog/Implementing-A-Copyless-Redis-Protocol-in-Rust-With-Parsing-Combinators

use crate::types::{BufSplit, RESPError, RedisBufSplit, RedisResult, RedisValueRef};
use bytes::BytesMut;
use memchr::memchr;
use tokio_util::codec::Decoder;

#[inline] // using inline attribute to give the compiler a hint to inline the function
fn word(buf: &BytesMut, pos: usize) -> Option<(usize, BufSplit)> {
    if buf.len() <= pos {
        return None;
    }

    // search for \r
    memchr(b'\r', &buf[pos..]).and_then(|end| {
        if pos + end + 1 >= buf.len() {
            None
        } else {
            // ch[pos]/r/n..
            Some((pos + end + 2, BufSplit(pos, pos + end)))
        }
    })
}

fn simple_string(buf: &BytesMut, pos: usize) -> RedisResult {
    match word(buf, pos) {
        Some((pos, word)) => Ok(Some((pos, RedisBufSplit::String(word)))),
        None => Ok(None),
    }
}

fn error(buf: &BytesMut, pos: usize) -> RedisResult {
    match word(buf, pos) {
        Some((pos, word)) => Ok(Some((pos, RedisBufSplit::Error(word)))),
        None => Ok(None),
    }
}

fn int(buf: &BytesMut, pos: usize) -> Result<Option<(usize, i64)>, RESPError> {
    match word(buf, pos) {
        Some((pos, word)) => {
            // get slice out of positions and convert it into str to parse it
            let s = str::from_utf8(&buf[word.0..word.1]).map_err(|_| RESPError::IntParseFailure)?;
            // parse i64 from str. the compiler infers the data type from the function's return type
            let i = s.parse().map_err(|_| RESPError::IntParseFailure)?;
            Ok(Some((pos, i)))
        }
        None => Ok(None),
    }
}

fn resp_int(buf: &BytesMut, pos: usize) -> RedisResult {
    match int(buf, pos) {
        Ok(Some((pos, int))) => Ok(Some((pos, RedisBufSplit::Int(int)))),
        Ok(None) => Ok(None),
        Err(e) => Err(e),
    }
}

fn bulk_string(buf: &BytesMut, pos: usize) -> RedisResult {
    match int(buf, pos)? {
        Some((pos, -1)) => Ok(Some((pos, RedisBufSplit::NullBulkString))),
        Some((pos, size)) if size >= 0 => {
            let total_size = pos + size as usize;
            if buf.len() < total_size + 2 {
                Ok(None) // data is not yet complete, still streaming
            } else {
                let buf_string = RedisBufSplit::String(BufSplit(pos, total_size));
                Ok(Some((total_size + 2, buf_string)))
            }
        }
        Some((_pos, bad_size)) => Err(RESPError::BadBulkStringSize(bad_size)),
        None => Ok(None),
    }
}

fn parse(buf: &BytesMut, pos: usize) -> RedisResult {
    if buf.is_empty() {
        return Ok(None);
    }

    match buf[pos] {
        b'+' => simple_string(buf, pos + 1),
        b'-' => error(buf, pos + 1),
        b'$' => bulk_string(buf, pos + 1),
        b':' => resp_int(buf, pos + 1),
        b'*' => array(buf, pos + 1),
        _ => Err(RESPError::UnknownStartingByte),
    }
}

fn array(buf: &BytesMut, pos: usize) -> RedisResult {
    match int(buf, pos)? {
        None => Ok(None),
        Some((pos, -1)) => Ok(Some((pos, RedisBufSplit::NullBulkString))),
        Some((pos, num_elements)) if num_elements >= 0 => {
            let mut values = Vec::with_capacity(num_elements as usize);
            let mut curr_pos = pos;
            for _ in 0..num_elements {
                match parse(buf, curr_pos)? {
                    Some((new_pos, value)) => {
                        curr_pos = new_pos;
                        values.push(value);
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((curr_pos, RedisBufSplit::Array(values))))
        }
        Some((_, bad_num_elements)) => Err(RESPError::BadArraySize((bad_num_elements))),
    }
}

// a struct to implement Decoder trait for, so tokio can use it
// deriving Default so we don't need to implement constructors for the struct
#[derive(Default)]
pub struct RespParser;

impl Decoder for RespParser {
    type Item = RedisValueRef;
    type Error = RESPError;
    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if buf.is_empty() {
            return Ok(None);
        }

        match parse(buf, 0)? {
            Some((pos, value)) => {
                // remove the parsed data from the buffer
                let data = buf.split_to(pos);
                // match the correct type
                Ok(Some(value.redis_value(&data.freeze()))) // freeze converts BytesMut(mutable buffer) into Bytes(immutable shared buffer)
            }
            None => Ok(None),
        }
    }
}
