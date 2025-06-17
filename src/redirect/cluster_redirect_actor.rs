use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use crate::redirect::messages::*;

// Peer control/status
pub struct PeerNode {
    pub reachable: bool,
    pub addr: String,
}

impl PeerNode {
    pub fn new(item: &String) -> Self {
        PeerNode {
            reachable: true,
            addr: item.to_string(),
        }
    }
}

///
/// ACTOR
///
pub struct ClusterRedirectActor {
    peers: Vec<PeerNode>,
}

impl ClusterRedirectActor {
    pub fn from_spec(address_peers: Vec<DistributedNodeSpec>) -> Self {
        ClusterRedirectActor {
            peers: address_peers
                .iter()
                .map(|itm| PeerNode::new(&itm.ip))
                .collect::<Vec<_>>(),
        }
    }

    pub fn new(address_peers: Vec<String>) -> Self {
        ClusterRedirectActor {
            peers: address_peers.iter().map(PeerNode::new).collect::<Vec<_>>(),
        }
    }
}

impl Actor for ClusterRedirectActor {
    type Context = Context<Self>;
}

impl Handler<UnicastMessage> for ClusterRedirectActor {
    type Result = ResponseActFuture<Self, bool>;

    fn handle(&mut self, msg: UnicastMessage, _ctx: &mut Self::Context) -> Self::Result {
        let index = msg.index;

        if !self.peers[msg.index].reachable {
            return Box::pin(async move { false }.into_actor(self));
        }

        let addr = self.peers[msg.index].addr.clone();
        let event = msg.to_event();

        let fut = async move { send_event(addr.clone(), &event).await };

        Box::pin(fut.into_actor(self).map(move |res, this, _ctx| {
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
        let targets = self
            .peers
            .iter()
            .skip(msg.skipped)
            .filter(|itm| itm.reachable)
            .map(|itm| itm.addr.clone())
            .collect::<Vec<_>>();
        let event = msg.to_event();

        let fut = async move {
            let mut failed_indices = Vec::new();

            for (index, addr) in targets.iter().enumerate() {
                if !send_event(addr.to_string(), &event).await {
                    failed_indices.push(index)
                }
            }

            failed_indices
        };

        Box::pin(fut.into_actor(self).map(|failed_indices, this, _ctx| {
            failed_indices.iter().for_each(|ind| {
                if this.peers[*ind].reachable {
                    println!(
                        "Send failed for {} , marked as unreachable",
                        this.peers[*ind].addr
                    );
                    this.peers[*ind].reachable = false;
                }
            });
        }))
    }
}

impl Handler<RecoveredMessage> for ClusterRedirectActor {
    type Result = ();

    fn handle(&mut self, msg: RecoveredMessage, _ctx: &mut Self::Context) -> Self::Result {
        if msg.index < self.peers.len() {
            self.peers[msg.index].reachable = true;
        }
    }
}
