use actix::prelude::*;

use serde_json;
use tokio::net::TcpStream;
use crate::common::event::Event;
use actix_async_handler::async_handler;
use std::pin::Pin;
use tokio::runtime::Runtime;
use std::thread;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;


fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}


#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
// Define a message that can be sent to the actor
pub struct NotifyRemoteMessage {
    pub kind: String,
    pub payload: String,
    pub keep_alive: bool
}

impl NotifyRemoteMessage {
    pub fn new<T: Serialize>(kind: &str, data:&T) -> Self {
        NotifyRemoteMessage {
            kind: kind.to_string(),
            payload: to_json_string(data).expect("Serializable should serialize without errors."),
            keep_alive: false,
        }
    }    

    pub fn from<T: Message + DeserializeOwned + Serialize>(message:&T) -> Self {
        NotifyRemoteMessage {
            kind: type_name::<T>().to_string(),
            payload: to_json_string(message).expect("Serializable should serialize without errors."),
            keep_alive: false,
        }
    }    

}


// Define the actor
pub struct RedirectActor {
   target_addr: String,
   connection: Option<TcpStream>
}

impl RedirectActor {
    pub fn new(target: &str) -> Self {
        RedirectActor {
            target_addr: target.to_string(),
            connection: None,
        }
    }

    pub fn new_string(target: &String) -> Self {
        RedirectActor {
            target_addr: target.clone(),
            connection: None,
        }
    }


    async fn get_new_connection(&self) -> Option<TcpStream>{
        match TcpStream::connect(self.target_addr.clone()).await {
            Ok(vl)=>Some(vl),
            Err(_)=>None            
        }
    }
}


// Implement the Actor trait for your actor
impl Actor for RedirectActor {
    type Context = Context<Self>; // This is the actor’s execution context

}


async fn send_event_to(target: String , event: Event){
    println!("[Redirector] Sent to  {:?}",target);
    
    match TcpStream::connect(target.clone()).await {
        Ok(mut conn)=>{
            match event.send_to(&mut conn).await {
                Ok(_)=>{
                    println!("[Redirector] Sent to  {:?}", event);
                },
                Err(err)=>{
                    println!("[Redirector] Failed send {:?}", err);
                }
            }
        },

        Err(err)=>print!("[Redirector] Failed connection {:?}", err)            
    };

}

impl Handler<NotifyRemoteMessage> for RedirectActor {
    type Result = ();

    fn handle(&mut self, msg: NotifyRemoteMessage, ctx: &mut Self::Context) -> Self::Result {
        //let mut event = Event::new(&msg.kind, &msg.payload);
        println!("[Redirector] SHOULD SEND TO {:?}",self.target_addr);
        tokio::spawn(send_event_to(self.target_addr.clone(), 
                                    Event::new(&msg.kind, &msg.payload)));

    }
}


/*
 thread::spawn(|| {
        // Create a new single-threaded Tokio runtime
        let rt = Runtime::new().expect("Failed to create runtime");

        rt.block_on(async {
            println!("Running async code in isolated Tokio runtime");
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            println!("Finished sleeping in isolated runtime");
        });
    });
*/
//#[async_handler]

                /*
                if self.connection.is_none() {
                    // init connection
                    self.connection = self.get_new_connection().await;

                    if self.connection.is_none() {
                        println!("[Redirector] Discarding send message, failed connection to {}", self.target_addr);
                        return;
                    }

                    println!("[Redirector] Connected to {}", self.target_addr);
                }

                // For now str.
                let mut event = Event::new(&msg.kind, &msg.payload);
                //let mut event = Event::from_serial(msg.kind, &msg.payload);

                let mut conn = self.get_new_connection().await;

                match event.send_to(&mut conn.expect("Not disconnected in the middle of event creation")).await {
                    Ok(_)=>{
                        println!("[Redirector] Sent to  {:?}", event);

                        if !msg.keep_alive{
                            self.connection = None;
                        }

                    },
                    Err(err)=>{
                        println!("[Redirector] Failed send {:?}", err);
                        self.connection = None;
                    }
                }

                */