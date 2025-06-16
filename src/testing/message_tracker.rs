use actix::prelude::*;

use crate::testing::actor_messages::*;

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

impl Handler<EventValidator> for MessageTracker {
    type Result = ();

    fn handle(&mut self, msg: EventValidator, _ctx: &mut Self::Context) -> Self::Result {
        #[cfg(feature = "test-verbose")]
        println!("[MESSAGE TRACKING] New message of type {:?}", msg);

        self.messages.push(msg);
    }
}

impl Handler<GetCheckpoint> for MessageTracker {
    type Result = Vec<EventValidator>;

    fn handle(&mut self, _msg: GetCheckpoint, _ctx: &mut Self::Context) -> Self::Result {
        let res = self.messages.clone();
        self.messages.clear();
        return res;
    }
}
