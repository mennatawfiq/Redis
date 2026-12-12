mod parser;
mod types;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use parser::RespParser;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::{Decoder, Framed};
use types::RedisValueRef;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379")
        .await
        .expect("Failed to establish TCP server");

    loop {
        let (mut stream, _) = listener
            .accept()
            .await
            .expect("Failed to accept a connection");

        tokio::spawn(async move { handle_connection(stream).await });
    }
}

async fn handle_connection(stream: TcpStream) {
    let (read_half, mut write_half) = stream.into_split();
    let mut parser = RespParser::default().framed(read_half);

    println!("Start reading stream");

    // parser.next() returns Option<Result<RedisValueRef, RESPError>>
    while let Some(value) = parser.next().await {
        match value {
            Ok(value) => {
                let response = handle_command(request);
                write_half
                    .write_all(response)
                    .await
                    .expect("Failed to write to stream");
            }
            Err(e) => {
                eprintln!("Failed to parse frame: {:?}", e);
                continue;
            }
        }
    }
}

fn handle_command(req: RedisValueRef) -> Bytes {
    b"+PONG\r\n"
    // match req{
    //   RedisValueRef::Array(item)=>{
    //     let command = match &item[0]{
    //       RedisValueRef::String(str)=>str.to_ascii_lowercase(),
    //       _=> return b"+ERR invalid command\r\n";
    //     };
    //     match command.as_slice(){
    //       b"ping"=>b"+PONG\r\n",
    //       b"echo"=>item.get(1).cloned().unwrap_or_else(|| RedisValueRef::NullBulkString),
    //       _=> RedisValueRef::Error(Bytes::from("ERR unknown command")),
    //     }
    //   },
    //   _ => RedisValueRef::Error(Bytes::from("ERR expected array")),
    // }
}
