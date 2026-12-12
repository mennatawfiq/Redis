mod parser;
mod types;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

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

        tokio::spawn(async move {
            let mut buf = [0; 1024];
            loop {
                let bytes_read = stream.read(&mut buf).await.expect("Failed to read stream");
                if bytes_read == 0 {
                    // the client disconnected
                    break;
                }
                stream
                    .write_all(b"+PONG\r\n")
                    .await
                    .expect("Failed to write to stream");
            }
        });
    }
}
