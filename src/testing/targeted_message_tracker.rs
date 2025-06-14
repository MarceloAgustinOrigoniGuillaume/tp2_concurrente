use actix::prelude::*;

use crate::deserial::event::Event;
use crate::testing::actor_messages::*;
use crate::testing::message_validator::*;



pub struct TargetedMessageTracker {
   messages: Vec<EventValidator>,
}

impl TargetedMessageTracker {
    pub fn new() -> Self {
        TargetedMessageTracker {
            messages: Vec::new(),
        }
    }
}

impl Actor for TargetedMessageTracker {
    type Context = Context<Self>;
}

impl Handler<TargetEventMessage> for TargetedMessageTracker {
    type Result = ();

    fn handle(&mut self, msg: TargetEventMessage, _ctx: &mut Self::Context) -> Self::Result {
        println!("[MESSAGE TRACKING] New message of type {} :: data {}", msg.event.event_type , msg.event.data);
        //EventValidator::from::<TargetEventMessage>(msg.event)
        self.messages.push(EventValidator::new(msg.target, msg.event));
    }
}

impl Handler<GetCheckpoint> for TargetedMessageTracker {
    type Result = Vec<EventValidator>;

    fn handle(&mut self, msg: GetCheckpoint, _ctx: &mut Self::Context) -> Self::Result {
        return self.messages.clone();
    }
}