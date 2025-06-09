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


use crate::configs::DeliveryCoordinatorSpec;



const MARK_IS_LEADER:i32 = -1;
pub type PeerNode = Addr<RedirectActor>;

//pub type RespondeHandler = TcpSender;//Addr<RedirectActor>;
pub type RespondeHandler = RedirectSender;//Addr<RedirectActor>;


fn map_to_peer(item : &String) -> PeerNode{
    return RedirectActor::new_str(item.clone()).start();
}


type TypeID = u64;

// Define the actor
pub struct DistributedManager {
    peers_addresses: Vec<String>,
    peers: Vec<PeerNode>,
    address: String,
    weight: usize,
    leader: Option<usize>,
    my_index: usize,
}

impl DistributedManager {
    pub fn new(address: String, address_peers: Vec<DeliveryCoordinatorSpec>) -> Self {
        let index = address_peers.iter().position(|itm| itm.ip == address)
                            .expect("Adress is on the valid ips on config");

        let weight = address_peers[index].weight;

        let peers = address_peers.iter()
                    .filter(|itm| itm.ip != address)
                    .map(|itm| itm.ip.clone())
                    .collect::<Vec<_>>();

        DistributedManager {
            peers_addresses: peers.clone(),
            peers: peers.iter().map(map_to_peer).collect::<Vec<_>>(),

            address: address,
            weight: weight,
            leader: None,
            my_index: index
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
        if (msg.number >= self.weight){
            println!("[Distributed Manager] Received ElectionMessage weight: {} vs mine {}, not ACK", msg.number, self.weight);
            return;
        }
        if let Some(index) = self.peers_addresses.iter().position(|adr| *adr == msg.address) {
            println!("[Distributed Manager] Received ElectionMessage SEND ACK TO {} with {} vs mine {}", msg.address, msg.number, self.weight);
            
            self.peers[index].do_send(
                NotifyRemoteMessage::from(&AckMessage::new(self.weight))
            )
        } else{
            println!("[Distributed Manager] Received Election from {} .. Not found on registered peers!", msg.address); 
        }
    }

    pub fn handle_ack(&mut self, msg: &AckMessage){
        println!("[Distributed Manager] Received ACK message");         
    }

    pub fn handle_new_leader(&mut self, msg: &NewLeaderMessage){
        if(self.has_leader()){
            println!("[Distributed Manager] Received Leader {} ... But had leader!! Ignore", msg.address); 
            return;
        }


        if let Some(index) = self.peers_addresses.iter().position(|adr| *adr == msg.address) {
            println!("[Distributed Manager] Received SET NEW Leader {} at {}", msg.address, index); 
            self.leader = Some(index);
        } else{
            println!("[Distributed Manager] Received New Leader {} Not found on registered peers!", msg.address); 
        }

    }


    pub fn send_election(&self){
        let elect = ElectionMessage::new(&self.address, self.weight);
        self.do_send_all(&elect);
    }


    pub fn has_leader(&self)->bool{
        return self.leader.is_some();
    }

    pub fn is_leader(&self)->bool{
        return self.leader.is_some_and(|leader| leader == self.my_index);
    }


}