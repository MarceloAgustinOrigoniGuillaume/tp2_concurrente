use actix::prelude::{Message};

#[derive(Message)]
#[rtype(result = "()")]
pub struct StartActor;

#[derive(Message)]
#[rtype(result = "()")]
pub struct StopActor;