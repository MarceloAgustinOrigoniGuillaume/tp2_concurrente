use actix::prelude::*;

use serde_json;
use tokio::{net::TcpStream, sync::Mutex};
use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::net::redirector::*;
use std::io::Error;
use async_trait::async_trait;
use std::sync::Arc;


pub struct RedirectSender<A: Actor> {
    target : Addr<A>,
}

impl<A> RedirectSender<A>
where A: Actor
 {
    pub fn new(target: Addr<A>) -> Self {
        RedirectSender { 
            target: target.clone(),
        }
    }
}


#[async_trait]
impl<A> Redirector for RedirectSender<A> 
where A: Actor
{
    async fn send_event<'a>(&'a mut self, event: Event){
        //self.target.send(NotifyRemoteMessage::from_event(&event)).await;
    }

    fn do_send_event(&mut self, event: Event){
        //self.target.do_send(NotifyRemoteMessage::from_event(&event));
    }


    fn do_send<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        //self.target.do_send(NotifyRemoteMessage::from(message));
    }

    async fn send<'a, T: Message + DeserializeOwned + Serialize + Sync>(&'a mut self, message:&T){
        //self.target.send(NotifyRemoteMessage::from(message)).await;
    }
}
