use actix::prelude::*;

use serde_json;
use tokio::net::TcpStream;
use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::net::tcp_sending::MultiTcpSender;
use crate::net::redirector::Redirector;
use async_trait::async_trait;

use std::pin::Pin;
use actix::fut::wrap_future;



fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}

#[derive(Message)]
#[rtype(result = "bool")] // Or another type, like Result<_, _>
// Define a message that can be sent to the actor
pub struct NotifyRemoteMessage {
    pub kind: String,
    pub payload: String,
}

impl NotifyRemoteMessage {
    pub fn new<T: Serialize>(kind: &str, data:&T) -> Self {
        NotifyRemoteMessage {
            kind: kind.to_string(),
            payload: to_json_string(data).expect("Serializable should serialize without errors."),
        }
    }    

    pub fn from<T: Message + DeserializeOwned + Serialize>(message:&T) -> Self {
        NotifyRemoteMessage {
            kind: type_name::<T>().to_string(),
            payload: to_json_string(message).expect("Serializable should serialize without errors."),
        }
    }    

    pub fn from_event(event:&Event) -> Self {
        NotifyRemoteMessage {
            kind: event.event_type.clone(),
            payload: event.data.clone(),
        }
    }    

}

// Define the actor
pub struct RedirectActor {
   target_addr: String,
   reachable: bool,
}

impl RedirectActor {
    pub fn new_str(target: String) -> Self {
        RedirectActor {
            target_addr: target,
            reachable: true,
        }
    }

    pub fn is_reachable(&self)->bool {
        return self.reachable;
    }

    pub fn assume_reachable(&mut self){
        self.reachable = true;
    }

    pub fn new_string(target: &String) -> Self {
        RedirectActor {
            target_addr: target.clone(),
            reachable: true,
        }
    }
    pub fn new(target: &str) -> Self {
        RedirectActor {
            target_addr: target.to_string(),
            reachable: true,
        }
    }
}


// Implement the Actor trait for your actor
impl Actor for RedirectActor {
    type Context = Context<Self>; // This is the actor’s execution context

}


impl Handler<NotifyRemoteMessage> for RedirectActor {
    type Result = ResponseActFuture<Self, bool>;

    fn handle(&mut self, msg: NotifyRemoteMessage, ctx: &mut Self::Context) -> Self::Result {
        let addr = self.target_addr.clone();
        let event = Event::new(&msg.kind, &msg.payload);


        let fut = async move {
            match MultiTcpSender::new(addr).await {
                Ok(mut connection) =>{
                    connection.send_event(event).await;
                    return true;        
                }

                Err(err)=>{
                    println!("[Redirect Actor] Failed connection: {}", err);
                    return false;
                }
            }
        };

        Box::pin(fut.into_actor(self)
            .map(|result, self_actor, _ctx| {
                println!("Checking reachable? {}", result);
                self_actor.reachable = result;
                result
            })
        )

    }
}














// For generic sending, without having NotifyRemoteMessage dependency.
pub struct RedirectSender {
    target : Addr<RedirectActor>,
}

impl RedirectSender {
    pub fn new(target: Addr<RedirectActor>) -> Self {
        RedirectSender { 
            target: target.clone(),
        }
    }
}


#[async_trait]
impl Redirector for RedirectSender {
    async fn send_event<'a>(&'a mut self, event: Event){
        self.target.send(NotifyRemoteMessage::from_event(&event)).await;
    }

    fn do_send_event(&mut self, event: Event){
        self.target.do_send(NotifyRemoteMessage::from_event(&event));
    }


    fn do_send<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        self.target.do_send(NotifyRemoteMessage::from(message));
    }

    async fn send<'a, T: Message + DeserializeOwned + Serialize + Sync>(&'a mut self, message:&T){
        self.target.send(NotifyRemoteMessage::from(message)).await;
    }
}