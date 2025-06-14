use actix::prelude::*;

use serde_json;
use std::any::type_name;
use serde::Serialize;
use serde::de::DeserializeOwned;
use async_trait::async_trait;

use crate::deserial::event::Event;


pub fn serialize_message<T: Message + DeserializeOwned + Serialize>(message:&T) -> Option<Event> {
    match serde_json::to_string(message) {
        Ok(payload) => Some(Event::new(type_name::<T>(), &payload)) ,
        Err(err) =>{
            println!("Failed get event, serialize message {}", err);
            None
        }
    } 
}


#[async_trait]
pub trait MessageSender {
    async fn send_event<'a>(&'a mut self, event: Event);
    fn do_send_event(&mut self, event: Event);

    async fn send<'a, T: Message + DeserializeOwned + Serialize + Sync>(&'a mut self, message:&T){
        if let Some(event) = serialize_message(message) {
            self.send_event(event).await
        }        
    }

    fn do_send<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        if let Some(event) = serialize_message(message) {
            self.do_send_event(event)
        }
    }

    async fn send_and_wait<A: Actor>(&mut self,_sender: Addr<A>, event: Event){
        self.send_event(event).await;
    }
}