use actix::prelude::*;

use crate::deserial::event::Event;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::deserial::event_sender::*;
use crate::deserial::message_sender::*;

use async_trait::async_trait;

//use crate::testing::log_sender::LogSender;
use crate::testing::actor_messages::EventValidator;
use crate::testing::message_tracker::MessageTracker;

//use std::sync::{Arc, Mutex};

use crate::testing::redirect::event_redirector::EventRedirector;

pub type DelegateEventRedirector = Box<dyn EventRedirector + Send>;
pub struct DynamicSender {
    pub redirector: DelegateEventRedirector,
    pub tracker: Addr<MessageTracker>,
}
impl DynamicSender {
    pub fn new(redirector: DelegateEventRedirector, tracker: Addr<MessageTracker>) -> Self {
        Self {
            redirector: redirector,
            tracker: tracker,
        }
    }
}
// For generic sending, without having AnycastMessage dependency.
pub struct DelegateSender {
    target: String,
    src: String,
    sender: DynamicSender,
}

impl DelegateSender {
    pub fn new(sender: DynamicSender, src: String, target: String) -> Self {
        DelegateSender {
            target: target,
            src: src,
            sender: sender,
        }
    }
}

#[async_trait]
impl MessageSender for DelegateSender {
    async fn send_event<'a>(&'a mut self, event: Event) {
        self.sender
            .redirector
            .do_send_to_external(&self.src, &self.target, event.clone());
        /*
        (self.sender.tracker).send(EventValidator::new(
                                        event, self.src.clone(),
                                        EventValidator::name_target(&self.target)
                                    )).await;
        */
    }

    fn do_send_event(&mut self, event: Event) {
        self.sender
            .redirector
            .do_send_to_external(&self.src, &self.target, event.clone());
        /*
        (self.sender.tracker).do_send(EventValidator::new(
                                        event, self.src.clone(),
                                        EventValidator::name_target(&self.target)
                                    ));
        */
    }
}
