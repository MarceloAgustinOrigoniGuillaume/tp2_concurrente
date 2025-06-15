use serde::Serialize;

use crate::deserial::event::Event;
use serde::de::DeserializeOwned;

use std::any::type_name;

//use crate::testing::cluster_sender::MessageHandler;


#[derive(Clone, Debug)]
pub struct EventValidator {
    pub event: Event,
    pub transmission_type: String
}

impl EventValidator {
    pub fn new(event:Event, transmission_type: String)->Self{
        EventValidator {
            event: event,
            transmission_type: transmission_type
        }
    }

    pub fn from<T>(event:Event)->Self{
        EventValidator {
            event: event,
            transmission_type: type_name::<T>().to_string()
        }
    }

}


impl EventValidator {

    pub fn has_type<T>(&self) -> bool{
        return self.event.event_type == type_name::<T>().to_string();
    }

    pub fn has_transmission_type<T>(&self) -> bool{
        return self.transmission_type == type_name::<T>().to_string();
    }

    pub fn created_after(&self) -> bool{
        return true;
    }



    pub fn type_is<T>(&self){
        assert_eq!(self.event.event_type, type_name::<T>().to_string(), "Event type is not right");
    }

    pub fn transmission_type_is<T>(&self){
        assert_eq!(self.transmission_type, type_name::<T>().to_string(), "Transmission type is not right");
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

    pub fn from_iter<K>(iterator: K) -> Self
    where K : IntoIterator<Item = EventValidator>
    {
        Self { messages: iterator.into_iter().collect::<Vec<_>>() }
    }

    pub fn iter(&self) -> std::slice::Iter<'_, EventValidator> {
        self.messages.iter()
    }
    // 'a
    pub fn replace_with<K>(&mut self, iterator: K)
    where K : IntoIterator<Item = EventValidator>
    {
        self.messages = iterator.into_iter().collect::<Vec<_>>();
    }


    pub fn push(&mut self, validator: EventValidator){
        self.messages.push(validator);
    }

    pub fn push_event(&mut self, event: Event){
        self.messages.push(EventValidator::new(event, "".to_string()));
    }


    pub fn len(&self)->usize{
        self.messages.len()
    }

    pub fn get(&self, index: usize) -> EventValidator{
        self.messages[index].clone()
    }


    pub fn assert<K: Fn(&EventValidator)>(&self, index: usize,validator: K){
        (validator)(&self.messages[index])
    }


    pub fn show(&self){

        let mut ind:usize = 0;
        println!("\n----------SHOW VALIDATOR MESSAGES {}",self.messages.len() );
        for message in &self.messages {
            println!("{} => {:?}", ind, message);
        }
        println!("----------SHOW VALIDATOR MESSAGES END\n");
    }

}