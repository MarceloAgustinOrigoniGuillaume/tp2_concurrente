use std::collections::HashMap;

use tokio::io::{AsyncRead};
use actix::prelude::*;

use futures::Stream;
use std::io;
use std::net::SocketAddr;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf};

use tokio::net::{TcpListener, TcpStream};

use crate::common::event::Event;

use std::any::type_name;
use serde::de::DeserializeOwned;

use actix::dev::ToEnvelope;
use std::sync::Arc;

type HandlerCallback<A> = Box<dyn Fn(Addr<A>, String) + Send + Sync>;

type EventHandler<A> = Arc<HandlerCallback<A>>;

type EventResolver<A> = Box<dyn Fn(String) -> Option<EventHandler<A>> + Send + Sync>;

type EventMapper<A> = HashMap<String, EventHandler<A>>;

pub async fn decode_next_event<R: AsyncRead + Unpin>(mut reader: R) -> Option<(io::Result<Event>, R)> {

    match Event::read_from(&mut reader).await {
        Ok(event) => Some((Ok(event), reader)),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => None,
        Err(e) => Some((Err(e), reader)),
    }
}

pub fn events_stream<R: AsyncRead + Unpin + Send + 'static>(
    base_reader: R,
) -> impl Stream<Item = io::Result<Event>> {
    futures::stream::unfold(base_reader, decode_next_event)
}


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
                        println!("[Event Stream Receiver] Got handler for event {:?} data {:?}", event.event_type, event.data);

                    },
                    None => println!("[Event Stream Receiver] Received not supported event {:?}", event.event_type)
                }
                
                //self.target.do_send(item);
            },

            Err(e) => eprintln!("Stream error: {}", e),
        }
        
    }
}



pub struct ResolverBuilder<A: Actor +  'static> {
    handlers: EventMapper<A>
}

impl<A> ResolverBuilder<A> where
    A: Actor + 'static {


    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    pub fn add_handler<M>(&mut self)
    where
        M: Message + DeserializeOwned + Send + 'static,
        A: Handler<M>,
        M::Result: Send,
        A::Context: ToEnvelope<A, M>
        //, <A as actix::Actor>::Context: ToEnvelope<A, M>
        ,
    {
        let key = type_name::<M>().to_string(); // could also allow a manual key

        self.handlers.insert(
            key,
            Arc::new(
            Box::new(|addr: Addr<A>, payload: String| {
                match serde_json::from_str::<M>(&payload) {
                    Ok(msg) => addr.do_send(msg),
                    Err(e) => eprintln!("Failed to deserialize {}: {}", type_name::<M>(), e),
                }
            })
            ),
        );
    }

    pub fn get_arc(&self) -> Arc<EventMapper<A>>{
        self.handlers.clone().into()
    }
}









// dyn Fn(Addr<A>, String) // Function that receives the target actor.. and the payload and internally does the dosend.

//StreamHandler<io::Result<Event>> + Unpin +
pub struct MessageListener<A: Actor +  'static> {
    actor : Addr<A>,
    bind_addr: SocketAddr,
    handlers: Arc<EventMapper<A>>
}

impl<A> MessageListener<A> where
    A: Actor + 'static {


    pub fn new(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: &str) -> Self {
        Self {
            actor: actor,
            bind_addr: bind_addr.parse().unwrap(),
            handlers: resolver.get_arc(),
        }
    }

    pub fn with_addr(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: SocketAddr) -> Self {
        Self {
            actor: actor,
            bind_addr,
            handlers: resolver.get_arc(),
        }
    }

    pub async fn listen_tcp(&self){


        match TcpListener::bind(self.bind_addr).await {

            Ok(listener) => {
                println!("Esperando conexiones! {:?}", self.bind_addr);
                
                while let Ok((mut stream, _peer_addr)) = listener.accept().await {
                    println!("[{:?}] Peer conectado", _peer_addr);
                    let handlers = Arc::clone(&self.handlers);

                    EventReceiver::<A>::create(|ctx| {
                        let (mut reader, write_half) = split(stream);

                        let fin_stream = events_stream(reader);

                        EventReceiver::<A>::add_stream(fin_stream, ctx);

                        EventReceiver::<A>::new(self.actor.clone(), _peer_addr,
                            Box::new(move |event_type: String| {
                                handlers.get(&event_type).cloned()
                            })
                            )
                    });
                }

                println!("Peer awaiting at {:?} finished", self.bind_addr);


            },            
            Err(e) => eprintln!("Failed to bind: {}", e),
        }
    }
}
        /*
        while let Ok((mut stream, addr)) = listener.accept().await {
            println!("[{:?}] Cliente conectado", addr);

            HelloServer::create(|ctx| {
            let (mut reader, write_half) = split(stream);

            /*
            let fin_stream = stream::unfold(reader, 
                move |mut state| async {
                match Event::read_from(&mut state).await {
                    Ok(event) => Some((Ok(event), state)),
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => None,
                    Err(e) => Some((Err(e), state)),
                }
            });
            */

            let fin_stream = streams::events_stream(reader);
    

            HelloServer::add_stream(fin_stream, ctx);
            //let write = Some(write_half);
            //let tcp_sender = TcpSender { write }.start();
            HelloServer { addr } //tcp_sender
        });
        */
