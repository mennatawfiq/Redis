use crate::encoder::RespEncoder;
use crate::parser::RespParser;
use crate::types::RedisValueRef;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::time::{Duration, Instant};
use tokio_util::codec::{FramedRead, FramedWrite};

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

#[derive(Clone)]
struct StoredValue {
    value: RedisValueRef,
    expires_at: Option<Instant>,
}

static STORAGE: LazyLock<Mutex<HashMap<RedisValueRef, StoredValue>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static LISTS: LazyLock<Mutex<HashMap<RedisValueRef, Vec<RedisValueRef>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub async fn handle_connection(stream: TcpStream) {
    let (read_half, write_half) = stream.into_split();

    let mut parser = FramedRead::new(read_half, RespParser::default());

    let mut writer = FramedWrite::new(write_half, RespEncoder::default());

    println!("Start reading stream");

    // parser.next() returns Option<Result<RedisValueRef, RESPError>>
    while let Some(value) = parser.next().await {
        match value {
            Ok(value) => {
                let response = handle_command(value);
                let _ = writer.send(response).await;
            }
            Err(e) => {
                eprintln!("Failed to parse frame: {:?}", e);
                continue;
            }
        }
    }
}

fn handle_command(req: RedisValueRef) -> RedisValueRef {
    match req {
        RedisValueRef::Array(item) => {
            let command = match &item[0] {
                RedisValueRef::String(str) => str.to_ascii_uppercase(),
                _ => return RedisValueRef::Error("+ERR invalid command".into()),
            };
            match command.as_slice() {
                b"PING" => RedisValueRef::SimpleString("PONG".into()),
                b"ECHO" => {
                    let msg = item
                        .get(1)
                        .cloned()
                        .unwrap_or_else(|| RedisValueRef::NullBulkString);
                    match msg {
                        RedisValueRef::String(msg) => RedisValueRef::String(msg),
                        _ => return RedisValueRef::NullBulkString,
                    }
                }
                b"SET" => {
                    if item.len() < 3 {
                        return RedisValueRef::Error("ERR syntax error".into());
                    }
                    let key = match &item[1] {
                        RedisValueRef::String(key) => RedisValueRef::String(key.clone()),
                        _ => return RedisValueRef::Error("ERR syntax error".into()),
                    };
                    let value = match &item[2] {
                        RedisValueRef::String(value) => RedisValueRef::String(value.clone()),
                        _ => return RedisValueRef::Error("ERR syntax error".into()),
                    };
                    let expiry = match parse_expiry(&item) {
                        Ok(expiry) => expiry,
                        Err(e) => return e,
                    };
                    let expires_at =
                        expiry.and_then(|duration| Instant::now().checked_add(duration));
                    if expiry.is_some() && expires_at.is_none() {
                        return RedisValueRef::Error("ERR failed to set expiration".into());
                    }
                    let stored_value = StoredValue { value, expires_at };
                    STORAGE.lock().unwrap().insert(key, stored_value);
                    RedisValueRef::SimpleString("OK".into())
                }
                b"GET" => {
                    if item.len() != 2 {
                        return RedisValueRef::Error("ERR syntax error".into());
                    }
                    let key = match &item[1] {
                        RedisValueRef::String(key) => RedisValueRef::String(key.clone()),
                        _ => return RedisValueRef::Error("ERR syntax error".into()),
                    };
                    let stored_value = STORAGE.lock().unwrap().get(&key).cloned();
                    match stored_value {
                        Some(stored_value) => {
                            let expires_at = stored_value.expires_at;
                            match expires_at {
                                Some(expires_at) if Instant::now() > expires_at => {
                                    STORAGE.lock().unwrap().remove(&key);
                                    return RedisValueRef::NullBulkString;
                                }
                                _ => return stored_value.value,
                            }
                        }
                        None => return RedisValueRef::NullBulkString,
                    }
                }
                b"RPUSH" => {
                    let len = item.len();
                    if len < 3 {
                        return RedisValueRef::Error("ERR syntax error".into());
                    }
                    let name = match &item[1] {
                        RedisValueRef::String(key) => RedisValueRef::String(key.clone()),
                        _ => return RedisValueRef::Error("ERR syntax error".into()),
                    };
                    let mut lists = LISTS.lock().unwrap();
                    let list = lists.entry(name).or_default();
                    for i in 2..len {
                        let value = match &item[i] {
                            RedisValueRef::String(value) => RedisValueRef::String(value.clone()),
                            _ => return RedisValueRef::Error("ERR syntax error".into()),
                        };
                        list.push(value);
                    }
                    return RedisValueRef::Int(list.len() as i64);
                }
                _ => RedisValueRef::Error("ERR unknown command".into()),
            }
        }
        _ => RedisValueRef::Error("ERR expected array".into()),
    }
}

fn parse_expiry(args: &[RedisValueRef]) -> Result<Option<Duration>, RedisValueRef> {
    match args.len() {
        3 => Ok(None),
        5 => {
            let option = match &args[3] {
                RedisValueRef::String(bytes) => bytes.as_ref(),
                _ => return Err(RedisValueRef::Error("ERR syntax error".into())),
            };
            let expiry = match &args[4] {
                RedisValueRef::String(ttl) => std::str::from_utf8(ttl.as_ref())
                    .ok()
                    .and_then(|t| t.parse::<u64>().ok()),
                _ => None,
            };
            let ttl = match expiry {
                Some(ttl) if ttl > 0 => ttl,
                _ => return Err(RedisValueRef::Error("ERR syntax error".into())),
            };

            match option.to_ascii_uppercase().as_slice() {
                b"EX" => Ok(Some(Duration::from_secs(ttl))),
                b"PX" => Ok(Some(Duration::from_millis(ttl))),
                _ => return Err(RedisValueRef::Error("ERR syntax error".into())),
            }
        }
        _ => return Err(RedisValueRef::Error("ERR syntax error".into())),
    }
}
