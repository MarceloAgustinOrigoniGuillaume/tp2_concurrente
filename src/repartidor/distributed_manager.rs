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
pub type RedirectType = Addr<RedirectActor>;

pub type RespondeHandler = RedirectSender;//Addr<RedirectActor>;

pub struct PeerNode {
    reachable: bool,
    redirector: RedirectType
}

impl PeerNode {
    pub fn new(item : &String) -> Self {
        PeerNode {
            reachable : true, 
            redirector: RedirectActor::new_str(item.clone()).start()
        }
    }

    pub async fn send<T: Message + DeserializeOwned + Serialize>(&mut self, message: &T){
        if self.reachable {
            match self.redirector.send(NotifyRemoteMessage::from(message)).await {
                Ok(false)=> {self.reachable = false;},
                _ =>{}
            }
        }    
    }

    pub fn do_send<T: Message + DeserializeOwned + Serialize>(&self, message: &T){
        self.redirector.do_send(NotifyRemoteMessage::from(message))
    }

    pub fn recovered(&mut self){
        self.reachable = true;
    }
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
    _received_ack: bool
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
            peers: peers.iter().map(PeerNode::new).collect::<Vec<_>>(),

            address: address,
            weight: weight,
            leader: None,
            my_index: index,
            _received_ack: true
        }
    }

    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        self.peers
            .iter_mut()
            .for_each(|coordinator| {
                coordinator.do_send(message);
            });
    }


    pub fn handle_election(&mut self, msg: &ElectionMessage){
        if msg.number >= self.weight{
            println!("[Distributed Manager] Received ElectionMessage weight: {} vs mine {}, not ACK", msg.number, self.weight);
            //self._received_ack = false; // Por las dudas tomalo como un ack. Que lo es a final
            return;
        }

        if let Some(index) = self.peers_addresses.iter().position(|adr| *adr == msg.address) {
            println!("[Distributed Manager] Received ElectionMessage SEND ACK TO {} with {} vs mine {}", msg.address, msg.number, self.weight);
            
            self.peers[index].do_send(&AckMessage::new(self.weight))
        } else{
            println!("[Distributed Manager] Received Election from {} .. Not found on registered peers!", msg.address); 
        }
    }

    pub fn received_ack(&self)-> bool{
        return self._received_ack;
    }

    pub fn handle_ack(&mut self, msg: &AckMessage){
        println!("[Distributed Manager] Received ACK message");
        self._received_ack = true;
    }

    pub fn handle_new_leader(&mut self, msg: &NewLeaderMessage){
        if self.has_leader(){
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

    pub fn send_election(&mut self){
        let elect = ElectionMessage::new(&self.address, self.weight);
        self._received_ack = false;
        self.do_send_all(&elect);
    }


    pub fn has_leader(&self)->bool{
        return self.leader.is_some();
    }

    pub fn is_leader(&self)->bool{
        return self.leader.is_some_and(|leader| leader == self.my_index);
    }


}