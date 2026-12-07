#![allow(unused_imports)]
use std::io::prelude::*;
use std::net::TcpListener;

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                println!("accepted new connection");
                let mut buf = [0; 1024];
                loop {
                    let bytes_read = stream.read(&mut buf).expect("Failed to read stream");
                    if bytes_read == 0 {
                        // the client disconnected
                        break;
                    }
                    stream
                        .write_all(b"+PONG\r\n")
                        .expect("Failed to write to stream");
                }
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
