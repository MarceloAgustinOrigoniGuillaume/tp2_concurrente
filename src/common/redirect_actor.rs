use actix::prelude::*;
//use serde::Serialize;
use serde_json;
use tokio::net::TcpStream;

use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;


fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}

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
}
impl Actor for RedirectActor {
    type Context = Context<Self>;
}
async fn send_event_to(target: String, event: Event) {
    let conn = match TcpStream::connect(target.clone()).await {
        Ok(vl) => Some(vl),
        Err(_) => None,
    };

    match event
        .send_to(&mut conn.expect("Not disconnected in the middle of event creation"))
        .await
    {
        Ok(_) => {
            println!("[RedirectActor] Sent to {:?}", target);
        }
        Err(err) => {
            println!(
                "[RedirectActor] Failed sent to {:?}, with error {:?}",
                target, err
            );
        }
    }
}

pub struct NotifyRemoteMessage {
    pub kind: String,
    pub payload: String,
    pub keep_alive: bool,
}
impl Message for NotifyRemoteMessage {
    type Result = ();
}
impl NotifyRemoteMessage {
    pub fn new<T: Serialize>(kind: &str, data: &T) -> Self {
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

    pub fn new_str(target: &String) -> Self {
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

impl Handler<NotifyRemoteMessage> for RedirectActor {
    type Result = ();
    fn handle(&mut self, msg: NotifyRemoteMessage, _ctx: &mut Self::Context) -> Self::Result {
        println!(
            "[RedirectActor] Should send {:?} to: {:?}",
            msg.kind, self.target_addr
        );
        tokio::spawn(send_event_to(
            self.target_addr.clone(),
            Event::new(&msg.kind, &msg.payload),
        ));
    }
}
