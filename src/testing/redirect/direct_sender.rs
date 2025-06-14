use actix::prelude::*;

use crate::deserial::event::Event;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::deserial::message_sender::MessageSender;

use async_trait::async_trait;
use crate::redirect::messages::AnycastMessage;

// For generic sending, without having AnycastMessage dependency.
pub struct DirectSender {
    //target : Addr<RedirectActor>,
}

impl DirectSender {
    pub fn new(
        //target: Addr<RedirectActor>
        ) -> Self {
        DirectSender { 
            //target: target.clone(),
        }
    }
}


#[async_trait]
impl MessageSender for DirectSender {
    async fn send_event<'a>(&'a mut self, event: Event){
        let msg = AnycastMessage::from_event(&event);
        println!("ASYNC SEND EV GOT MSG ANY CAST? {:?}", msg);
        //let _ = self.target.send(AnycastMessage::from_event(&event)).await;
    }

    fn do_send_event(&mut self, event: Event){
        let msg = AnycastMessage::from_event(&event);
        println!("EV GOT MSG ANY CAST? {:?}", msg);
        //self.target.do_send(msg);
    }


    fn do_send<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        let msg = AnycastMessage::from(message);
        println!("GOT MSG SERIAL ANY CAST? {:?}", msg);
        //self.target.do_send(AnycastMessage::from(message));
    }

    async fn send<'a, T: Message + DeserializeOwned + Serialize + Sync>(&'a mut self, message:&T){
        let msg = AnycastMessage::from(message);
        println!("ASYNC SEND GOT MSG SERIAL ANY CAST? {:?}", msg);
        //let _ = self.target.send(AnycastMessage::from(message)).await;
    }
}