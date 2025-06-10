use actix::prelude::*;

use serde_json;
use tokio::{net::TcpStream, sync::Mutex};
use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::net::redirector::*;
use std::io::Error;
use async_trait::async_trait;
use std::sync::Arc;
use std::net::SocketAddr;

// Send methods...
pub async fn send_event_to(conn: &mut TcpStream, event: Event){
    match event.send_to(conn).await {
        Ok(_)=>{
            println!("[TCP Sending] to {:?} sent {}", conn.peer_addr(), event.event_type);
        },
        Err(err)=>{
            println!("[TCP Sending] Failed send to {:?} {}",conn.peer_addr(), err);
        }
    }
}


pub async fn send_event_new_conn(target: String, event: Event){
    match TcpStream::connect(target.clone()).await {
        Ok(mut conn)=>{
            send_event_to(&mut conn, event).await;
        },

        Err(err)=>println!("[TCP Sending] Failed connection {}", err)            
    };
}


pub async fn send_event_sync(target: SocketAddr, event: Event){
    match TcpStream::connect(target).await {
        Ok(mut conn)=>{
            send_event_to(&mut conn, event).await;
        },

        Err(err)=>println!("[TCP Sending] Failed connection {}", err)            
    };
}









pub struct TcpSender {
    target : String,
}

impl TcpSender {
    pub fn new(target: String) -> Self {
        TcpSender { 
            target: target,
        }
    }
}


#[async_trait]
impl Redirector for TcpSender {
    async fn send_event<'a>(&'a mut self, event: Event){
        send_event_new_conn(self.target.clone(), event).await;
    }

    fn do_send_event(&mut self, event: Event){
        tokio::spawn(send_event_new_conn(self.target.clone(), event));
    }
}


pub struct MultiTcpSender {
    connection : TcpStream,
}


//Arc::new(Mutex::new(
impl MultiTcpSender {
    pub async fn new(target: String) -> Result<Self, Error> {
        Ok(MultiTcpSender { 
            connection: TcpStream::connect(target).await?,
        })
    }
}


#[async_trait]
impl Redirector for MultiTcpSender {
    async fn send_event<'a>(&'a mut self, event: Event){
        send_event_to(&mut self.connection, event).await;
    }

    // New connection to avoid sharing.
    fn do_send_event(&mut self, event: Event){
        match self.connection.peer_addr() {
            Ok(peer)=>{
                tokio::spawn(send_event_sync(peer, event));
            },
            Err(_)=>{}
        }
    }
}