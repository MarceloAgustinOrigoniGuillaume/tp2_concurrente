use std::collections::HashMap;

use tokio::io::{AsyncRead};
use actix::prelude::*;

use futures::Stream;
use std::io;
use std::net::SocketAddr;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf};

use tokio::net::{TcpListener, TcpStream};

use crate::common::event::Event;
use crate::common::event_receiver::*;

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

    pub fn add_message<M>(&mut self)
    where
        M: Message + DeserializeOwned + Send + 'static,
        A: Handler<M>,
        M::Result: Send,
        A::Context: ToEnvelope<A, M>
    {
        let key = type_name::<M>().to_string(); // could also allow a manual key

        self.add_handler(key,
            Box::new(|addr: Addr<A>, payload: String| {
                match serde_json::from_str::<M>(&payload) {
                    Ok(msg) => addr.do_send(msg),
                    Err(e) => eprintln!("Failed to deserialize {}: {}", type_name::<M>(), e),
                }
            })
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
            Box::new(|addr: Addr<A>, payload: String| {
                match serde_json::from_str::<M>(&payload) {
                    Ok(msg) => addr.do_send(msg),
                    Err(e) => eprintln!("Failed to deserialize {}: {}", type_name::<M>(), e),
                }
            })
        );
    }


    pub fn add_handler(&mut self, key: String, handler: HandlerCallback<A>){
        self.handlers.insert(
            key,
            Arc::new(handler),
        );
    }


    pub fn get_arc(&self) -> Arc<EventMapper<A>>{
        self.handlers.clone().into()
    }
}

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

    pub fn with_string(actor: Addr<A>, resolver: &ResolverBuilder<A>, bind_addr: String) -> Self {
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