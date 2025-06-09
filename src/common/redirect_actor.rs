use actix::prelude::*;

use serde_json;
use tokio::net::TcpStream;
use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::net::tcp_sending::TcpSender;
use crate::net::redirector::Redirector;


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
}

impl RedirectActor {
    pub fn new(target: &str) -> Self {
        RedirectActor {
            target_addr: target.to_string(),
        }
    }

    pub fn new_string(target: &String) -> Self {
        RedirectActor {
            target_addr: target.clone(),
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


impl Handler<NotifyRemoteMessage> for RedirectActor {
    type Result = ();

    fn handle(&mut self, msg: NotifyRemoteMessage, ctx: &mut Self::Context) -> Self::Result {
        TcpSender::new(self.target_addr.clone())
            .do_send_event(Event::new(&msg.kind, &msg.payload));

    }
}