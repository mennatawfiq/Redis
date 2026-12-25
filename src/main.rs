mod encoder;
mod helpers;
mod parser;
mod types;

use helpers::handle_connection;
use tokio::net::TcpListener;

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
