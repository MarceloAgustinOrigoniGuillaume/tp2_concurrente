use actix::prelude::*;
use serde::Serialize;

// Define a message that can be sent to the actor

#[derive(Serialize)]
pub struct MyData {
    pub name: String,
    pub value: u32,
}

#[derive(Serialize)]
#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct PrintMessage{
    pub message: String
}

impl PrintMessage {
    pub fn new(msg: &str) -> Self {
        PrintMessage {
            message: msg.to_string(),
        }
    }
}