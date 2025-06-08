use tokio::io::{AsyncRead};
use actix::prelude::*;

use futures::Stream;
use std::io;
use std::net::SocketAddr;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf};

use tokio::net::{TcpListener, TcpStream};

use crate::common::event::Event;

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
}

impl<A> EventReceiver<A>
where
    A: Actor + 'static,
{
    pub fn new(target: Addr<A>, remote_target: SocketAddr) -> Self {
        Self {
            target: target,
            remote_target: remote_target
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
                println!("Received event NOW: type: {:?} data: {:?}", event.event_type, event.data);
                //self.target.do_send(item);
            },

            Err(e) => eprintln!("Stream error: {}", e),
        }
        
    }
}












//StreamHandler<io::Result<Event>> + Unpin +
pub struct MessageListener<A: Actor +  'static> {
    actor : Addr<A>,
    bind_addr: SocketAddr,
}

impl<A> MessageListener<A> where
    A: Actor + 'static {


    pub fn new(actor: Addr<A>, bind_addr: &str) -> Self {
        Self {
            actor: actor,
            bind_addr: bind_addr.parse().unwrap(),
        }
    }

    pub fn with_addr(actor: Addr<A>, bind_addr: SocketAddr) -> Self {
        Self {
            actor: actor,
            bind_addr,
        }
    }




    pub async fn listen_tcp(&self){

        match TcpListener::bind(self.bind_addr).await {

            Ok(listener) => {
                println!("Esperando conexiones! {:?}", self.bind_addr);
                
                while let Ok((mut stream, _peer_addr)) = listener.accept().await {
                    println!("[{:?}] Peer conectado", _peer_addr);

                    EventReceiver::<A>::create(|ctx| {
                        let (mut reader, write_half) = split(stream);

                        let fin_stream = events_stream(reader);

                        EventReceiver::<A>::add_stream(fin_stream, ctx);

                        EventReceiver::<A>::new(self.actor.clone(), _peer_addr)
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
