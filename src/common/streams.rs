use std::collections::HashMap;

use actix::prelude::*;

//use futures::Stream;
use std::net::SocketAddr;

use tokio::io::{ split};

use tokio::net::{TcpListener};// TcpStream

use crate::common::event_receiver::*;

use std::any::type_name;
use serde::de::DeserializeOwned;

use actix::dev::ToEnvelope;

//type HandlerCallback<A> = fn(Addr<A>, String);//Box<dyn Fn(Addr<A>, String) + Send + Sync>;

//type EventHandler<A> = Arc<HandlerCallback<A>>;

//type EventResolver<A> = Box<dyn Fn(String) -> Option<EventHandler<A>> + Send + Sync>;


type EventMapper<A> = HashMap<String, HandlerCallback<A>>;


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


    pub fn get_arc(&self) -> EventMapper<A>{
        self.handlers.clone()
    }
}

//StreamHandler<io::Result<Event>> + Unpin +
pub struct MessageListener<A: Actor +  'static> {
    actor : Addr<A>,
    bind_addr: SocketAddr,
    handlers: EventMapper<A>
}

impl<A> EventResolver<A> for MessageListener<A> 
where A: Actor + 'static 
{
    fn resolve(&self, event_type: String) -> Option<HandlerCallback<A>> {
        self.handlers.get(&event_type).copied()
    }
}



impl<A> MessageListener<A> where
    A: Actor + 'static {


    pub fn new(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: &str) -> Self {
        Self {
            actor,
            bind_addr: bind_addr.parse().unwrap(),
            handlers: resolver.get_arc(),
        }
    }

    pub fn with_string(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: String) -> Self {
        Self {
            actor,
            bind_addr: bind_addr.parse().unwrap(),
            handlers: resolver.get_arc(),
        }
    }

    pub fn with_addr(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: SocketAddr) -> Self {
        Self {
            actor,
            bind_addr,
            handlers: resolver.get_arc(),
        }
    }

    pub async fn listen_tcp(&self){


        match TcpListener::bind(self.bind_addr).await {

            Ok(listener) => {
                println!("Esperando conexiones! {:?}", self.bind_addr);
                
                while let Ok((stream, _peer_addr)) = listener.accept().await {
                    //println!("[TCP Listener] New connection opened for [{:?}] ", _peer_addr);

                    let mut receiver = EventReceiver::<A, MessageListener<A>>::new(self.actor.clone(), _peer_addr, self);

                    let ( mut reader, _write_half) = split(stream);

                    receiver.process_stream(&mut reader).await;
                }

                println!("Peer awaiting at {:?} finished", self.bind_addr);


            },            
            Err(e) => eprintln!("Failed to bind: {}", e),
        }
    }
}