use std::net::SocketAddr;

use actix::{Actor, ActorFutureExt, Addr, Context, Handler, Message, StreamHandler, WrapFuture};
use actix_async_handler::async_handler;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split, WriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::LinesStream;

use pedidos_rust::repartidor::streams::MessageListener;
use pedidos_rust::repartidor::streams::ResolverBuilder;

use pedidos_rust::common::event::Event;

use pedidos_rust::repartidor::coordinator::*; 
use pedidos_rust::repartidor::messages::*; 

#[actix_rt::main]
async fn main() {
    let addr = CoordinatorActor::new().start();
    let mut resolver = ResolverBuilder::new();


    resolver.add_handler::<EchoMessage>();

    let mut listener = MessageListener::new(addr, &resolver, "127.0.0.1:7878");


    listener.listen_tcp().await;
}
