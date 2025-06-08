use actix::prelude::*;

use serde::Serialize;

use crate::common::redirect_actor::*;
// Define a message that can be sent to the actor
#[derive(Serialize)]
struct MyData {
    name: String,
    value: u32,
}



#[derive(Serialize)]
pub struct PrintMessage{
    message: String
}

impl PrintMessage {
    pub fn new(msg: &str) -> Self {
        PrintMessage {
            message: msg.to_string(),
        }
    }
}



// Implement the Message trait for the message type
impl Message for PrintMessage {
    type Result = u32; // This message does not return a result
}

// Define the actor
pub struct BaseActor {
   last_message_info: String,
   message_count : u32,
   nodes: Addr<RedirectActor>
}

impl BaseActor {
    pub fn new(nodes: Addr<RedirectActor>) -> Self {
        BaseActor {
            last_message_info: "".to_string(),
            message_count: 0,
            nodes: nodes
        }
    }
}

// Implement the Actor trait for your actor
impl Actor for BaseActor {
    type Context = Context<Self>; // This is the actor’s execution context
}

// Implement a message handler for the actor
impl Handler<PrintMessage> for BaseActor {
    type Result = u32;

    fn handle(&mut self, msg: PrintMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Actor] Received: {} count curr: {} == {}", msg.message, self.message_count, msg.message == "SEND");

        if msg.message == "SEND" {
            //println!("PUSH NOTIF MESSAGE!");
            self.nodes.do_send(NotifyRemoteMessage::new("PRINT", 
                            &MyData{name: self.last_message_info.clone(), value: self.message_count}));
        }

        self.last_message_info = msg.message.clone();
        self.message_count += 1;


        return self.message_count;
    }
}
