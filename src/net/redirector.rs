use actix::prelude::*;

use serde_json;
use crate::common::event::Event;
use std::any::type_name;
use serde::Serialize;
use serde::de::DeserializeOwned;
use async_trait::async_trait;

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
pub trait Redirector {
    async fn send_event<'a>(&'a mut self, event: Event);
    fn do_send_event(&mut self, event: Event);

    async fn send<'a, T: Message + DeserializeOwned + Serialize + Sync>(&'a mut self, message:&T){
        match serialize_message(message) {
            Some(event) => {
                self.send_event(event).await
            }
            None=>{
            }
        }        
    }

    fn do_send<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        match serialize_message(message) {
            Some(event) => {
                self.do_send_event(event)
            }
            None=>{
            }
        }
    }

    async fn send_and_wait<A: Actor>(&mut self,sender: Addr<A>, event: Event){
        self.send_event(event).await;
    }
}