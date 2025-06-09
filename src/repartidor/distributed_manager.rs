use actix::prelude::*;

use std::collections::HashMap;

use crate::common::redirect_actor::*;

use crate::repartidor::messages::{Order, Location};
use crate::repartidor::distributed_messages::*;


use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;

use rand::thread_rng;
use rand::Rng;

use rand::prelude::SliceRandom;

use crate::net::tcp_sending::TcpSender;
use serde::Serialize;
use serde::de::DeserializeOwned;


const MARK_IS_LEADER:i32 = -1;
pub type PeerNode = Addr<RedirectActor>;




//pub type RespondeHandler = TcpSender;//Addr<RedirectActor>;
pub type RespondeHandler = RedirectSender;//Addr<RedirectActor>;


fn map_to_peer(address : &&str) -> PeerNode{
    return RedirectActor::new(address).start();
}


type TypeID = u64;

// Define the actor
pub struct DistributedManager {
    peers: Vec<PeerNode>,
    address: String,
    weight: usize,
    leader: Option<i32>,
}

impl DistributedManager {
    pub fn new(address: String, weight: usize, address_peers: Vec<&str>) -> Self {
        let peers = address_peers.iter().filter(|itm| itm.to_string() != address)
                            .map(map_to_peer)
                            .collect::<Vec<_>>();

        DistributedManager {
            peers: peers,
            address: address,
            weight: weight,
            leader: None,
        }
    }

    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&self, message:&T){
        self.peers
            .iter()
            .for_each(|coordinator| {
                coordinator.do_send(
                    NotifyRemoteMessage::from(message)
                );
            });
    }


    pub fn handle_election(&mut self, msg: &ElectionMessage){
        println!("[Distributed Manager] Received ElectionMessage? {} with {}", msg.address, msg.number);         


    }

    pub fn handle_ack(&mut self, msg: &AckMessage){
        println!("[Distributed Manager] Received ACK message");         
    }

    pub fn handle_new_leader(&mut self, msg: &NewLeaderMessage){
        if(self.has_leader()){
            println!("[Distributed Manager] Received Leader {} ... But had leader!! Ignore", msg.address); 
            return;
        }

        println!("[Distributed Manager] Received SET NEW Leader {}", msg.address); 

        //self.peers
        self.leader = Some(MARK_IS_LEADER);
    }


    pub fn send_election(&self){
        let elect = ElectionMessage::new(&self.address, self.weight);
        self.do_send_all(&elect);
    }


    pub fn has_leader(&self)->bool{
        return self.leader.is_some();
    }

    pub fn is_leader(&self)->bool{
        return self.leader.is_some_and(|leader| leader == MARK_IS_LEADER);
    }


}