use serde::Serialize;

use crate::deserial::event::Event;
use serde::de::DeserializeOwned;

use std::any::type_name;

//use crate::testing::cluster_sender::MessageHandler;


#[derive(Clone, Debug)]
pub struct EventValidator {
    pub event: Event
}

impl EventValidator {

    pub fn type_is<T>(&self){
        assert_eq!(self.event.event_type, type_name::<T>().to_string(), "Event type is not right");
    }

    pub fn data_is(&self, data: String){
        assert_eq!(self.event.data, data, "Event data is not right");
    }

    pub fn deserial<T: DeserializeOwned>(&self) -> Option<T>{
        match serde_json::from_str::<T>(&self.event.data) {
            Ok(msg) => Some(msg),
            Err(e) => {
                eprintln!("Failed to deserialize target {}: {}", type_name::<T>(), e);
                None
            },
        }
    }

}


#[derive(Debug)]
pub struct MessageValidator {
    messages: Vec<EventValidator>,
}

impl MessageValidator {
    pub fn new() -> Self {
        Self { messages: Vec::new() }
    }
    pub fn from(messages: Vec<EventValidator>) -> Self {
        Self { messages: messages }
    }

    pub fn push(&mut self, event: Event){
        self.messages.push(EventValidator{event:event});
    }

    pub fn len(&self)->usize{
        self.messages.len()
    }

    pub fn get(&self, index: usize) -> EventValidator{
        self.messages[index].clone()
    }
}