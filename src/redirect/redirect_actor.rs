use actix::prelude::*;

use crate::redirect::messages::*;


//NotifyRemoteMessage

pub struct RedirectActor {
   target_addr: String,
}

impl RedirectActor {
    pub fn new_str(target: String) -> Self {
        RedirectActor {
            target_addr: target,
        }
    }

    pub fn new_string(target: &String) -> Self {
        RedirectActor {
            target_addr: target.clone(),
        }
    }
    pub fn new(target: &str) -> Self {
        RedirectActor {
            target_addr: target.to_string(),
        }
    }
}


// Implement the Actor trait for your actor
impl Actor for RedirectActor {
    type Context = Context<Self>; // This is the actor’s execution context

}


impl Handler<AnycastMessage> for RedirectActor {
    type Result = ResponseActFuture<Self, bool>;

    fn handle(&mut self, msg: AnycastMessage, _ctx: &mut Self::Context) -> Self::Result {
        let addr = self.target_addr.clone();
        let event = msg.to_event();


        let fut = async move {
            send_event(addr, &event).await
        };

        Box::pin(fut.into_actor(self))
    }
}