//use tokio::io::{AsyncRead};
//use futures::Stream;
//use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf};

use std::sync::Arc;

use actix::prelude::*;

use std::io;
use std::net::SocketAddr;


use crate::common::event::Event;



type HandlerCallback<A> = Box<dyn Fn(Addr<A>, String) + Send + Sync>;

type EventHandler<A> = Arc<HandlerCallback<A>>;

type EventResolver<A> = Box<dyn Fn(String) -> Option<EventHandler<A>> + Send + Sync>;

// Generic intermediate actor
pub struct EventReceiver< A>
where
    A: Actor,
{
    target: Addr<A>,
    remote_target: SocketAddr,
    resolver: EventResolver<A>   
}

impl<A> EventReceiver<A>
where
    A: Actor + 'static,
{
    pub fn new(target: Addr<A>, remote_target: SocketAddr, resolver: EventResolver<A>) -> Self {
        Self {
            target: target,
            remote_target: remote_target,
            resolver: resolver
        }
    }
}

impl<A> Actor for EventReceiver<A>
where
    A: Actor + 'static,
{
    type Context = Context<Self>;
    //fn started(&mut self, ctx: &mut Self::Context) {
    //    ctx.add_stream(self.stream.clone());
    //}
}

impl<A> StreamHandler<io::Result<Event>> for EventReceiver<A>
where
    A: Actor + 'static,
{
    fn handle(&mut self, item: io::Result<Event>, _ctx: &mut Self::Context) {
        match item {
            Ok(event) => {
            
                match (*self.resolver)(event.event_type.clone()) {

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