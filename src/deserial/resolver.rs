use actix::prelude::*;
use actix::dev::ToEnvelope;

use std::collections::HashMap;
use std::any::type_name;

use serde::de::DeserializeOwned;

use crate::deserial::event_receiver::*;

pub type EventMapper<A> = HashMap<String, HandlerCallback<A>>;


pub struct ResolverBuilder<A: Actor +  'static> {
    handlers: EventMapper<A>
}

impl<A> Default for ResolverBuilder<A>
where
    A: Actor + 'static
 {
    fn default() -> Self {
        Self::new()
    }
}

impl<A> ResolverBuilder<A> where
    A: Actor + 'static {


    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    pub fn add_message<M>(&mut self)
    where
        M: Message + DeserializeOwned + Send + 'static,
        A: Handler<M>,
        M::Result: Send,
        A::Context: ToEnvelope<A, M>
    {
        let key = type_name::<M>().to_string(); // could also allow a manual key

        self.add_handler(key,
            |addr: Addr<A>, payload: String| {
                match serde_json::from_str::<M>(&payload) {
                    Ok(msg) => addr.do_send(msg),
                    Err(e) => eprintln!("Failed to deserialize {}: {}", type_name::<M>(), e),
                }
            }
        );
    }

    pub fn add_key_message<M>(&mut self, key: &str)
    where
        M: Message + DeserializeOwned + Send + 'static,
        A: Handler<M>,
        M::Result: Send,
        A::Context: ToEnvelope<A, M>
    {
        self.add_handler(key.to_string(),
            |addr: Addr<A>, payload: String| {
                match serde_json::from_str::<M>(&payload) {
                    Ok(msg) => addr.do_send(msg),
                    Err(e) => eprintln!("Failed to deserialize {}: {}", type_name::<M>(), e),
                }
            }
        );
    }


    pub fn add_handler(&mut self, key: String, handler: HandlerCallback<A>){
        self.handlers.insert(
            key,
            handler//Arc::new(handler),
        );
    }


    pub fn build_handlers(&self) -> EventMapper<A>{
        self.handlers.clone()
    }

    pub fn resolve(&self, event_type: String) -> Option<HandlerCallback<A>> {
        self.handlers.get(&event_type).copied()
    }
}