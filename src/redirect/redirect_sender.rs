use actix::prelude::*;


use crate::deserial::event::Event;


use serde::Serialize;
use serde::de::DeserializeOwned;


use crate::deserial::message_sender::MessageSender;
use async_trait::async_trait;

use crate::redirect::redirect_actor::RedirectActor;
use crate::redirect::messages::AnycastMessage;

// For generic sending, without having AnycastMessage dependency.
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
impl MessageSender for RedirectSender {
    async fn send_event<'a>(&'a mut self, event: Event){
        let _ = self.target.send(AnycastMessage::from_event(&event)).await;
    }

    fn do_send_event(&mut self, event: Event){
        self.target.do_send(AnycastMessage::from_event(&event));
    }


    fn do_send<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        self.target.do_send(AnycastMessage::from(message));
    }

    async fn send<'a, T: Message + DeserializeOwned + Serialize + Sync>(&'a mut self, message:&T){
        let _ = self.target.send(AnycastMessage::from(message)).await;
    }
}