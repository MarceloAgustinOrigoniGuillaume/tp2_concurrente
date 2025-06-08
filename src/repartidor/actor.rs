use actix::prelude::*;

use serde::Serialize;

use crate::common::redirect_actor::*;

use crate::repartidor::messages::*;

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
    type Result = ();

    fn handle(&mut self, msg: PrintMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Actor] Received: {} count curr: {} == {}", msg.message, self.message_count, msg.message == "SEND");

        if msg.message == "SEND" {
            //println!("PUSH NOTIF MESSAGE!");
            self.nodes.do_send(NotifyRemoteMessage::new("PRINT", 
                            &MyData{name: self.last_message_info.clone(), value: self.message_count}));
        }

        self.last_message_info = msg.message.clone();
        self.message_count += 1;
    }
}
