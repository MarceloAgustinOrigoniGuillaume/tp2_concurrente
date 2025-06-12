use actix::prelude::*;

use std::net::SocketAddr;
use tokio::net::{TcpListener};// TcpStream
use tokio::io::{ split};

//use serde::de::DeserializeOwned;

use crate::deserial::event_receiver::*;
use crate::deserial::resolver::*;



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
            handlers: resolver.build_handlers(),
        }
    }

    pub fn with_string(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: String) -> Self {
        Self {
            actor,
            bind_addr: bind_addr.parse().unwrap(),
            handlers: resolver.build_handlers(),
        }
    }

    pub fn with_addr(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: SocketAddr) -> Self {
        Self {
            actor,
            bind_addr,
            handlers: resolver.build_handlers(),
        }
    }

    pub async fn listen_tcp(&self){


        match TcpListener::bind(self.bind_addr).await {

            Ok(listener) => {
                println!("Esperando conexiones! {:?}", self.bind_addr);
                
                while let Ok((stream, _peer_addr)) = listener.accept().await {
                    //println!("[TCP Listener] New connection opened for [{:?}] ", _peer_addr);
                    let mut receiver = EventReceiver::<A, MessageListener<A>>::new(self.actor.clone(), self);

                    let ( mut reader, _write_half) = split(stream);

                    receiver.process_stream(&mut reader).await;
                }

                println!("Peer awaiting at {:?} finished", self.bind_addr);


            },            
            Err(e) => eprintln!("Failed to bind: {}", e),
        }
    }
}