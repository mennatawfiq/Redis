mod encoder;
mod parser;
mod types;

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use encoder::RespEncoder;
use futures_util::{SinkExt, StreamExt};
use parser::RespParser;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{FramedRead, FramedWrite};
use types::RedisValueRef;

static STORAGE: LazyLock<Mutex<HashMap<RedisValueRef, RedisValueRef>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379")
        .await
        .expect("Failed to establish TCP server");

    loop {
        let (stream, _) = listener
            .accept()
            .await
            .expect("Failed to accept a connection");

        tokio::spawn(async move { handle_connection(stream).await });
    }
}

async fn handle_connection(stream: TcpStream) {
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
                RedisValueRef::String(str) => str.to_ascii_lowercase(),
                _ => return RedisValueRef::Error("+ERR invalid command".into()),
            };
            match command.as_slice() {
                b"ping" => RedisValueRef::SimpleString("PONG".into()),
                b"echo" => {
                    let msg = item
                        .get(1)
                        .cloned()
                        .unwrap_or_else(|| RedisValueRef::NullBulkString);
                    match msg {
                        RedisValueRef::String(msg) => RedisValueRef::String(msg),
                        _ => return RedisValueRef::NullBulkString,
                    }
                }
                b"set" => {
                    let key = item
                        .get(1)
                        .cloned()
                        .unwrap_or_else(|| RedisValueRef::NullBulkString);
                    let value = item
                        .get(2)
                        .cloned()
                        .unwrap_or_else(|| RedisValueRef::NullBulkString);
                    let mut storage = STORAGE.lock().unwrap();
                    storage.insert(key, value);
                    RedisValueRef::SimpleString("OK".into())
                }
                b"get" => {
                    let key = item
                        .get(1)
                        .cloned()
                        .unwrap_or_else(|| RedisValueRef::NullBulkString);
                    let storage = STORAGE.lock().unwrap();
                    let value = storage.get(&key);
                    match value {
                        Some(item) => item.to_owned(),
                        None => RedisValueRef::NullBulkString,
                    }
                }
                _ => RedisValueRef::Error("+ERR unknown command".into()),
            }
        }
        _ => RedisValueRef::Error("+ERR expected array".into()),
    }
}
