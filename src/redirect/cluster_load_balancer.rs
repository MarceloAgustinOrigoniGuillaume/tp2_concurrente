use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use crate::redirect::messages::*;

//use crate::deserial::message_sender::MessageSender;

pub struct ClusterNode {
    pub reachable: bool,
    pub addr: String,
}

impl ClusterNode {
    pub fn new(item: &String) -> Self {
        ClusterNode {
            reachable: true,
            addr: item.clone(),
        }
    }
}

pub struct ClusterLoadBalancer {
    cluster_nodes: Vec<ClusterNode>,
}

// .rev() Reverse for higher weight first. More likely the leader since bully algorithm is used.
impl ClusterLoadBalancer {
    pub fn new(cluster_addresses: Vec<DistributedNodeSpec>) -> Self {
        ClusterLoadBalancer {
            cluster_nodes: cluster_addresses
                .iter()
                .rev()
                .map(|itm| ClusterNode::new(&itm.ip))
                .collect::<Vec<_>>(),
        }
    }

    pub fn from_str(cluster_addresses: Vec<String>) -> Self {
        ClusterLoadBalancer {
            cluster_nodes: cluster_addresses
                .iter()
                .rev()
                .map(ClusterNode::new)
                .collect::<Vec<_>>(),
        }
    }
}

impl Actor for ClusterLoadBalancer {
    type Context = Context<Self>;
}

impl Handler<AnycastMessage> for ClusterLoadBalancer {
    type Result = ResponseActFuture<Self, bool>;

    fn handle(&mut self, msg: AnycastMessage, _ctx: &mut Self::Context) -> Self::Result {
        let targets = self
            .cluster_nodes
            .iter()
            //.filter(|itm| itm.reachable)
            .map(|itm| itm.addr.clone())
            .collect::<Vec<_>>();

        let event = msg.to_event();

        let fut = async move {
            let mut failed_indices = Vec::new();

            for (index, addr) in targets.iter().enumerate() {
                if send_event(addr.to_string(), &event).await {
                    return failed_indices;
                } else {
                    failed_indices.push(index)
                }
            }

            failed_indices
        };

        Box::pin(fut.into_actor(self).map(|failed_indices, this, _ctx| {
            failed_indices.iter().for_each(|ind| {
                if this.cluster_nodes[*ind].reachable {
                    println!(
                        "Send failed for {} , should mark as unreachable, not used yet.",
                        this.cluster_nodes[*ind].addr
                    );
                    this.cluster_nodes[*ind].reachable = false;
                }
            });

            failed_indices.len() < this.cluster_nodes.len()
        }))
    }
}
