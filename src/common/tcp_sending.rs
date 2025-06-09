use actix::prelude::*;

use serde_json;
use tokio::net::TcpStream;
use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;

pub async fn send_event_to(target: String , event: Event){
    match TcpStream::connect(target.clone()).await {
        Ok(mut conn)=>{
            match event.send_to(&mut conn).await {
                Ok(_)=>{
                    println!("[Redirector] to {:?} sent {}", target, event.event_type);
                },
                Err(err)=>{
                    println!("[Redirector] Failed send to {:?} {}",target, err);
                }
            }
        },

        Err(err)=>println!("[Redirector] Failed connection {}", err)            
    };

}

pub fn get_event_from<T: Message + DeserializeOwned + Serialize>(message:&T) -> Option<Event>{
    match serde_json::to_string(message) {
        Ok(payload) => Some(Event::new(type_name::<T>(), &payload)) ,
        Err(err) =>{
            println!("Failed get event, serialize message {}", err);
            None
        }
    } 
}

pub fn spawn_send_event<T: Message + DeserializeOwned + Serialize>(target: String , message:&T){
    match get_event_from(message) {
        Some(event) => {
            tokio::spawn(send_event_to(target, event));
        }
        None=>{

        }
    }
}