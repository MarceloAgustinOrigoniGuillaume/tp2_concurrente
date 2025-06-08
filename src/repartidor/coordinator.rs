use actix::prelude::*;

use serde::Serialize;

use crate::common::redirect_actor::*;
use crate::repartidor::messages::*;

// Define the actor
pub struct CoordinatorActor {
   last_message_info: String,
   message_count : u32,
}

impl CoordinatorActor {
    pub fn new() -> Self {
        CoordinatorActor {
            last_message_info: "".to_string(),
            message_count: 0,
        }
    }
}

// Implement the Actor trait for your actor
impl Actor for CoordinatorActor {
    type Context = Context<Self>; // This is the actor’s execution context
}

// Implement a message handler for the actor
impl Handler<PrintMessage> for CoordinatorActor {
    type Result = ();

    fn handle(&mut self, msg: PrintMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor Coordinator] Received: {} count curr: {} == {}", msg.message, self.message_count, msg.message == "SEND");

        self.last_message_info = msg.message.clone();
        self.message_count += 1;

    }
}


// Implement a message handler for the actor
impl Handler<EchoMessage> for CoordinatorActor {
    type Result = ();

    fn handle(&mut self, msg: EchoMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinador Repartidor ECHO] Received: {} count echo left: {}", msg.message, msg.count);
        self.message_count += 1;

        //if msg.should_forward() {
        //    self.nodes.do_send(NotifyRemoteMessage::new("ECHO", &(msg.forward())));            
        //}
    }
}
