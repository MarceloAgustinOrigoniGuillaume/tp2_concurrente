use actix::prelude::*;

use crate::deserial::event::Event;
use crate::testing::actor_messages::*;
use crate::testing::message_validator::*;



pub struct MessageTracker {
   messages: Vec<EventValidator>,
}

impl MessageTracker {
    pub fn new() -> Self {
        MessageTracker {
            messages: Vec::new(),
        }
    }
}

impl Actor for MessageTracker {
    type Context = Context<Self>;
}

impl Handler<EventMessage> for MessageTracker {
    type Result = ();

    fn handle(&mut self, msg: EventMessage, _ctx: &mut Self::Context) -> Self::Result {
        println!("[MESSAGE TRACKING] New message of type {} :: data {}", msg.event.event_type , msg.event.data);
        
        self.messages.push(EventValidator::new(msg.event, msg.transmission_type));
    }
}



impl Handler<TargetEventMessage> for MessageTracker {
    type Result = ();

    fn handle(&mut self, msg: TargetEventMessage, _ctx: &mut Self::Context) -> Self::Result {
        println!("[MESSAGE TRACKING] New message of type {} :: data {}", msg.event.event_type , msg.event.data);
        //EventValidator::from::<TargetEventMessage>(msg.event)
        self.messages.push(EventValidator::new(msg.event, msg.target));
    }
}




impl Handler<GetCheckpoint> for MessageTracker {
    type Result = Vec<EventValidator>;

    fn handle(&mut self, msg: GetCheckpoint, _ctx: &mut Self::Context) -> Self::Result {
        let res = self.messages.clone();
        self.messages.clear();
        return res;
    }
}


