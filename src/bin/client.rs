use actix::prelude::*;
use std::thread;
//use std::time::Duration;
use tokio::net::TcpStream;

//use pedidos_rust::actor::*;
use std::io::Write;

use pedidos_rust::common::event::Event;
//use serde::Serialize;

use pedidos_rust::common::redirect_actor::*; 
use pedidos_rust::repartidor::actor::*; 
use pedidos_rust::repartidor::messages::*; 

/*
#[derive(Serialize)]
struct MyData {
    name: String,
    value: i32,
}
*/




/*
async fn connect_to()->Result<(), Box<dyn std::error::Error>>{
    let mut stream = TcpStream::connect("127.0.0.1:7878").await?;
    println!("[Client] Connected to server");



    let mut event = Event::from_serial("ping", &MyData{name:"MARCOS\nmore".to_string(), value:34});

    event.send_to(&mut stream).await?;
    event.send_to(&mut stream).await?;
    event.send_to(&mut stream).await?;
    event.send_to(&mut stream).await?;

    println!("[Client] Sent event {:?}", event);

    let event2 = Event::new("CLOSE", "NOW!");

    event2.send_to(&mut stream).await?;

    println!("[Client] Sent event AGIAN {:?}", event2);

    Ok(())
}
*/


#[actix_rt::main] // Required to run Actix system (like tokio's #[tokio::main])
async fn main() {
    println!("Hello, world! client!");
    //connect_to().await;

    let remote_addr = RedirectActor::new("127.0.0.1:7878").start();

    let addr = BaseActor::new(remote_addr).start();


    addr.send(PrintMessage::new("SOME")).await;
    addr.send(PrintMessage::new("MORE")).await;
    addr.send(PrintMessage::new("SEND")).await;
    addr.send(PrintMessage::new("KEEP")).await;
    addr.send(PrintMessage::new("OF")).await;
    addr.send(PrintMessage::new("SEND")).await;
    addr.send(PrintMessage::new("THAT")).await;
    let _ = addr.send(PrintMessage::new("SEND")).await;
    
    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
    println!("FINISHED!");


}
