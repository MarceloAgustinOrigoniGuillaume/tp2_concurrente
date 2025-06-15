use actix::prelude::{Message};
use crate::deserial::event::Event;

use crate::testing::message_validator::EventValidator;

#[derive(Message, Debug)]
#[rtype(result = "()")]
pub struct EventMessage {
    pub transmission_type: String,
    pub event: Event
}


#[derive(Message, Debug)]
#[rtype(result = "()")]
pub struct TargetEventMessage {
    pub target: String,
    pub event: Event
}


#[derive(Message)]
#[rtype(result = "Vec<EventValidator>")]
pub struct GetCheckpoint {}