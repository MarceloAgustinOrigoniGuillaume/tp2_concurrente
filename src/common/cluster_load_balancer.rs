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
pub struct AnycastMessage {
    pub kind: String,
    pub payload: String,
}

impl AnycastMessage {
    pub fn from<T: Message + DeserializeOwned + Serialize>(message:&T) -> Self {
        AnycastMessage {
            kind: type_name::<T>().to_string(),
            payload: to_json_string(message).expect("Serializable should serialize without errors."),
        }
    }    

    pub fn from_event(event:&Event) -> Self {
        AnycastMessage {
            kind: event.event_type.clone(),
            payload: event.data.clone(),
        }
    }    
}

pub struct ClusterNode {
    pub reachable: bool,
    pub addr: String,
}

impl ClusterNode {
    pub fn new(item : &String) -> Self {
        ClusterNode {
            reachable : true, 
            addr: item.clone()
        }
    }
}






// Define the actor
pub struct ClusterLoadBalancer {
   cluster_nodes: Vec<ClusterNode>,
}


// .rev() Reverse for higher weight first. More likely the leader since bully algorithm is used.
impl ClusterLoadBalancer {
    pub fn new(cluster_addresses: Vec<DistributedNodeSpec>) -> Self {
        ClusterLoadBalancer {
            cluster_nodes: cluster_addresses.iter().rev().map(|itm| ClusterNode::new(&itm.ip)).collect::<Vec<_>>(),
        }
    }

    pub fn from_str(cluster_addresses: Vec<String>) -> Self {
        ClusterLoadBalancer {
            cluster_nodes: cluster_addresses.iter().rev().map(ClusterNode::new).collect::<Vec<_>>(),
        }
    }
}


// Implement the Actor trait for your actor
impl Actor for ClusterLoadBalancer {
    type Context = Context<Self>; // This is the actor’s execution context
}


impl Handler<AnycastMessage> for ClusterLoadBalancer {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: AnycastMessage, _ctx: &mut Self::Context) -> Self::Result {
        
        let targets = self.cluster_nodes.iter()
                    //.filter(|itm| itm.reachable)
                    .map(|itm| itm.addr.clone()).collect::<Vec<_>>();

        let event = Event::new(&msg.kind, &msg.payload);

        let fut = async move {
            let mut failed_indices = Vec::new();

            for (index, addr) in targets.iter().enumerate() {
                match MultiTcpSender::new(addr.to_string()).await {
                    Ok(mut connection) =>{
                        connection.send_event(event.clone()).await;
                        return failed_indices;
                    }

                    Err(err)=>{
                        //println!("[Cluster Load balancer] Failed connection: {}", err);
                        failed_indices.push(index)
                    }
                };
            }

            failed_indices
        };

        Box::pin(fut.into_actor(self).map(|failed_indices, this, _ctx| {
                failed_indices.iter().for_each(|ind| {
                    if this.cluster_nodes[*ind].reachable {
                        println!("Send failed for {} , should mark as unreachable, not used yet.", this.cluster_nodes[*ind].addr);
                        this.cluster_nodes[*ind].reachable = false;                        
                    }
                });
            }))
    }
}