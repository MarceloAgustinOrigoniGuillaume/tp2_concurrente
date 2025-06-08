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



#[derive(Serialize)]
#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct EchoMessage{
    pub message: String,
    pub count:u32
}

impl EchoMessage {
    pub fn new(msg: &str, count: u32) -> Self {
        EchoMessage {
            message: msg.to_string(),
            count: count
        }
    }

    pub fn should_forward(&self)-> bool{
        return self.count > 0;
    }

    pub fn forward(&self) -> Self{
        return EchoMessage {
            message: self.message.clone(),
            count: self.count-1
        }
    }
}