use actix::prelude::*;

use serde_json;
use crate::common::event::Event;


use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::net::tcp_sending::MultiTcpSender;
use crate::net::redirector::Redirector;
use crate::configs::DistributedNodeSpec;



fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}


#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
// Define a message that can be sent to the actor
pub struct RecoveredMessage {
    pub index: usize,
}



#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
// Define a message that can be sent to the actor
pub struct BroadCastMessage {
    pub skipped: usize,
    pub kind: String,
    pub payload: String,
}

impl BroadCastMessage {
    pub fn from<T: Message + DeserializeOwned + Serialize>(message:&T) -> Self {
        BroadCastMessage {
            kind: type_name::<T>().to_string(),
            skipped: 0,
            payload: to_json_string(message).expect("Serializable should serialize without errors."),
        }
    }    

    pub fn from_event(event:&Event) -> Self {
        BroadCastMessage {
            kind: event.event_type.clone(),
            skipped: 0,
            payload: event.data.clone(),
        }
    }    
}

#[derive(Message)]
#[rtype(result = "bool")] // Or another type, like Result<_, _>
// Define a message that can be sent to the actor
pub struct UnicastMessage {
    pub index: usize,
    pub kind: String,
    pub payload: String,
}

impl UnicastMessage {
    pub fn from<T: Message + DeserializeOwned + Serialize>(index: usize, message:&T) -> Self {
        UnicastMessage {
            kind: type_name::<T>().to_string(),
            index: index,
            payload: to_json_string(message).expect("Serializable should serialize without errors."),
        }
    }    

    pub fn from_event(index: usize, event:&Event) -> Self {
        UnicastMessage {
            kind: event.event_type.clone(),
            index: index,
            payload: event.data.clone(),
        }
    }    
}






pub struct PeerNode {
    pub reachable: bool,
    pub addr: String,
}

impl PeerNode {
    pub fn new(item : &String) -> Self {
        PeerNode {
            reachable : true, 
            addr: item.clone()
        }
    }
}






// Define the actor
pub struct ClusterRedirectActor {
   peers: Vec<PeerNode>,
}

impl ClusterRedirectActor {
    pub fn from_spec(address_peers: Vec<DistributedNodeSpec>) -> Self {
        ClusterRedirectActor {
            peers: address_peers.iter().map(|itm| PeerNode::new(&itm.ip)).collect::<Vec<_>>(),
        }
    }

    pub fn new(address_peers: Vec<String>) -> Self {
        ClusterRedirectActor {
            peers: address_peers.iter().map(PeerNode::new).collect::<Vec<_>>(),
        }
    }
}


// Implement the Actor trait for your actor
impl Actor for ClusterRedirectActor {
    type Context = Context<Self>; // This is the actor’s execution context
}


impl Handler<UnicastMessage> for ClusterRedirectActor {
    type Result = ResponseActFuture<Self, bool>;

    fn handle(&mut self, msg: UnicastMessage, _ctx: &mut Self::Context) -> Self::Result {
        let index = msg.index;

        if !self.peers[msg.index].reachable {
            return Box::pin(async move{false}.into_actor(self));
        }

        let addr = self.peers[msg.index].addr.clone();
        let event = Event::new(&msg.kind, &msg.payload);

        let fut = async move {
            match MultiTcpSender::new(addr).await {
                Ok(mut connection) =>{
                    connection.send_event(event).await;
                    true
                }

                Err(err)=>{
                    //println!("[Cluster Redirect Actor] Failed connection: {}", err);
                    false
                }
            }
        };

        Box::pin(fut.into_actor(self)
            .map(move |res, this, _ctx| {
               if !res {
                 this.peers[index].reachable = false;
                 //println!("Unicast send failed for {} , marked as unreachable", this.peers[index].addr);
               } 
                
               res
           }))
    }
}


impl Handler<BroadCastMessage> for ClusterRedirectActor {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: BroadCastMessage, _ctx: &mut Self::Context) -> Self::Result {
        let targets = self.peers.iter().skip(msg.skipped)
                    .filter(|itm| itm.reachable)
                    .map(|itm| itm.addr.clone()).collect::<Vec<_>>();
        let event = Event::new(&msg.kind, &msg.payload);

        let fut = async move {

            let mut failed_indices = Vec::new();

            for (index, addr) in targets.iter().enumerate() {
                match MultiTcpSender::new(addr.to_string()).await {
                    Ok(mut connection) =>{
                        connection.send_event(event.clone()).await;
                    }

                    Err(err)=>{
                        //println!("[Cluster Redirect Actor] Failed connection: {}", err);

                        failed_indices.push(index)
                    }
                };
            }

            failed_indices
        };

        Box::pin(fut.into_actor(self).map(|failed_indices, this, _ctx| {
                failed_indices.iter().for_each(|ind| {
                    if this.peers[*ind].reachable {
                        println!("Send failed for {} , marked as unreachable", this.peers[*ind].addr);
                        this.peers[*ind].reachable = false;                        
                    }
                });

            }))
    }
}


impl Handler<RecoveredMessage> for ClusterRedirectActor {
    type Result = ();

    fn handle(&mut self, msg: RecoveredMessage, _ctx: &mut Self::Context) -> Self::Result {
        if msg.index < self.peers.len(){
            self.peers[msg.index].reachable = true;
        }
    }
}
