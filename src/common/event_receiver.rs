//use tokio::io::{AsyncRead};
//use futures::Stream;
//use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf};

use std::sync::Arc;

use actix::prelude::*;

use std::io;
use std::net::SocketAddr;
use tokio::io::{AsyncRead};


use crate::common::event::Event;


pub type HandlerCallback<A> = fn(Addr<A>, String);//Box<dyn Fn(Addr<A>, String) + Send + Sync>;

pub trait EventResolver<A: Actor> {
    fn resolve(&self, event_type: String) -> Option<HandlerCallback<A>>;
}

pub async fn decode_next_event<R: AsyncRead + Unpin>(reader: &mut R) -> Option<io::Result<Event>> {

    match Event::read_from(reader).await {
        Ok(event) => Some(Ok(event)),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => None,
        Err(e) => Some(Err(e)),
    }
}

//type EventHandler<A> = Arc<HandlerCallback<A>>;

//type EventResolver<A> = Box<dyn Fn(String) -> Option<EventHandler<A>> + Send + Sync>;
//type EventResolver<A> = fn(String) -> Option<EventHandler<A>>; //Box<dyn Fn(String) -> Option<EventHandler<A>> + Send + Sync>;

// Generic intermediate actor
pub struct EventReceiver<'a, A, T : EventResolver<A> >
where
    A: Actor,
{
    target: Addr<A>,
    remote_target: SocketAddr,
    resolver: &'a T
}

impl<'a, A, T> EventReceiver<'a, A, T>
where
    A: Actor + 'static,
    T : EventResolver<A> + std::marker::Unpin + 'static,
{
    pub fn new(target: Addr<A>, remote_target: SocketAddr, resolver: &'a T) -> Self {
        Self {
            target: target,
            remote_target: remote_target,
            resolver: resolver
        }
    }

    fn handle_event(&mut self, item: io::Result<Event>) {
        match item {
            Ok(event) => {
            
                match self.resolver.resolve(event.event_type.clone()) {

                    Some(handler)=>{
                        //println!("[Event Stream Receiver] Got handler for event {:?} data {:?}", event.event_type, event.data);
                        handler(self.target.clone(), event.data);
                    },
                    None => println!("[Event Stream Receiver] Received not supported event {:?}", event.event_type)
                }
                
            },

            Err(e) => eprintln!("Stream error: {}", e),
        }
    }

    pub async fn process_stream<R: AsyncRead + Unpin>(&mut self, reader: &mut R){
        while let Some(event) = decode_next_event(reader).await {
            self.handle_event(event)
        }
    }
}


/*
impl<'a, A, T> Actor for EventReceiver<'a, A, T>
where
    A: Actor + 'static,
    T : EventResolver<A> + std::marker::Unpin + 'static,
{
    type Context = Context<Self>;
    //fn started(&mut self, ctx: &mut Self::Context) {
    //    ctx.add_stream(self.stream.clone());
    //}
}

impl<'a, A, T> StreamHandler<io::Result<Event>> for EventReceiver<'a, A, T>
where
    A: Actor + 'static,
    T : EventResolver<A> + std::marker::Unpin + 'static,
{
    fn handle(&mut self, item: io::Result<Event>, _ctx: &mut Self::Context) {
        match item {
            Ok(event) => {
            
                match self.resolver.resolve(event.event_type.clone()) {

                    Some(handler)=>{
                        //println!("[Event Stream Receiver] Got handler for event {:?} data {:?}", event.event_type, event.data);
                        handler(self.target.clone(), event.data);
                    },
                    None => println!("[Event Stream Receiver] Received not supported event {:?}", event.event_type)
                }
                
            },

            Err(e) => eprintln!("Stream error: {}", e),
        }
        
    }
}

*/