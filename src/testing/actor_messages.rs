use actix::prelude::Message;

use serde::de::DeserializeOwned;

use crate::deserial::event::Event;
use std::any::type_name;
use std::time::Instant;

#[derive(Message, Debug, Clone)]
#[rtype(result = "()")]
pub struct EventValidator {
    pub event: Event,
    pub target: String,
    pub src: String,
    pub timestamp: Instant,
}

impl EventValidator {
    pub fn new(event: Event, src: String, target: String) -> Self {
        Self {
            event: event,
            target: target,
            src: src,
            timestamp: Instant::now(),
        }
    }

    pub fn with(event: Event, timestamp: Instant, src: String, target: String) -> Self {
        Self {
            event: event,
            target: target,
            src: src,
            timestamp: timestamp,
        }
    }

    pub fn from<T>(event: Event, src: String) -> Self {
        Self {
            event: event,
            target: type_name::<T>().to_string(),
            src: src,
            timestamp: Instant::now(),
        }
    }

    pub fn name_target(target: &String) -> String {
        return format!("ADDR_TARGET_MESSAGE({})", target);
    }
}

impl EventValidator {
    pub fn has_source_str(&self, src: &String) -> bool {
        return self.src == *src;
    }

    pub fn before_instant(&self, instant: &Instant) -> bool {
        return self.timestamp < *instant;
    }

    pub fn before(&self, other: &EventValidator) -> bool {
        return self.timestamp < other.timestamp;
    }


    pub fn has_type<T>(&self) -> bool {
        return self.event.event_type == type_name::<T>().to_string();
    }

    pub fn has_target<T>(&self) -> bool {
        return self.target == type_name::<T>().to_string();
    }

    pub fn has_target_str(&self, target: &String) -> bool {
        return self.target == *target;
    }

    pub fn created_after(&self) -> bool {
        return true;
    }

    pub fn type_is<T>(&self) {
        assert_eq!(
            self.event.event_type,
            type_name::<T>().to_string(),
            "Event type is not right"
        );
    }

    pub fn target_is<T>(&self) {
        assert_eq!(
            self.target,
            type_name::<T>().to_string(),
            "Message Target is not right"
        );
    }

    pub fn target_is_str(&self, target: &String) {
        assert_eq!(self.target, *target, "Message Target is not right");
    }

    pub fn source_is_str(&self, src: &String) {
        assert_eq!(self.src, *src, "Message Source is not right");
    }

    pub fn data_is(&self, data: String) {
        assert_eq!(self.event.data, data, "Event data is not right");
    }

    pub fn deserial<T: DeserializeOwned>(&self) -> Option<T> {
        match serde_json::from_str::<T>(&self.event.data) {
            Ok(msg) => Some(msg),
            Err(e) => {
                eprintln!("Failed to deserialize target {}: {}", type_name::<T>(), e);
                None
            }
        }
    }
}

#[derive(Message)]
#[rtype(result = "Vec<EventValidator>")]
pub struct GetCheckpoint {}

/*
#[derive(Message, Debug)]
#[rtype(result = "()")]
pub struct EventMessage {
    pub event: Event,
    pub target: String,
    pub src: String,
    pub timestamp: Instant
}

impl EventMessage {
    pub fn new(event:Event, timestamp: Instant, src: String,target: String)->Self{
        Self {
            event: event,
            target: target,
            src:src,
            timestamp: timestamp,
        }
    }

    pub fn from<T>(timestamp: Instant,src: String,event:Event)->Self{
        Self {
            event: event,
            target: type_name::<T>().to_string(),
            src:src,
            timestamp: timestamp,
        }
    }

    pub fn to_validator(&self) -> EventValidator {
        EventValidator::new(
            self.event.clone(), self.timestamp.clone(), self.src.clone(), self.target.clone())
    }
}



*/
