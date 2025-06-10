use actix::prelude::*;


use crate::common::redirect_actor::*;

use crate::repartidor::distributed_messages::*;




use serde::Serialize;
use serde::de::DeserializeOwned;


use crate::configs::DistributedNodeSpec;

pub type RedirectType = Addr<RedirectActor>;

pub type RespondeHandler = RedirectSender;//Addr<RedirectActor>;

pub struct PeerNode {
    reachable: bool,
    redirector: RedirectType,
    //addr: String,
}

impl PeerNode {
    pub fn new(item : &String) -> Self {
        PeerNode {
            reachable : true, 
            //addr:item.to_string(),
            redirector: RedirectActor::new_str(item.clone()).start()
        }
    }

    pub async fn send<T: Message + DeserializeOwned + Serialize>(&mut self, message: &T){
        if self.reachable {
            if let Ok(false) = self.redirector.send(NotifyRemoteMessage::from(message)).await {self.reachable = false;}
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
    // Reference to peers, their address and the redirect managers
    peers_addresses: Vec<String>,
    peers: Vec<PeerNode>,

    // My info on the 'Cluster'
    pub address: String,
    pub weight: usize,
    my_index: usize,

    //State info
    leader: Option<usize>,
    _received_ack: bool,
    missed_hearbeats: usize,
}

impl DistributedManager {
    pub fn new(address: String, address_peers: Vec<DistributedNodeSpec>) -> Self {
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

            address,
            weight,
            leader: None,
            my_index: index,
            _received_ack: true,
            missed_hearbeats: 0
        }
    }

    fn get_my_index(&self)->usize{
        self.peers_addresses.len()
    }

    pub fn handle_heartbeat(&mut self,msg: &LeaderHearbeat){
        
        if self.leader.is_none() {
            println!("[Distributed Manager] Before Actual start, received leader heartbeat from {}", msg.address);
            return;
        }

        self.missed_hearbeats = 0;
    }
    pub fn missed_heartbeat(&mut self) -> usize{
        self.missed_hearbeats +=1;
        return self.missed_hearbeats;
    }

    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        self.peers
            .iter_mut()
            .for_each(|coordinator| {
                coordinator.do_send(message);
            });
    }

    pub fn do_send_higher<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){
        self.peers
            .iter_mut()
            .skip(self.my_index)
            .for_each(|coordinator| {
                coordinator.do_send(message);
            });
    }


    pub fn handle_election(&mut self, msg: &ElectionMessage){
        if self.weight < msg.number{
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
        self._received_ack
    }

    pub fn handle_ack(&mut self, _msg: &AckMessage){
        println!("[Distributed Manager] Received ACK message");
        self._received_ack = true;
    }
    pub fn send_heartbeat(&mut self){
        let msg = LeaderHearbeat::new(&self.address);
        
        self.do_send_all(&msg);        
    }

    pub fn set_self_leader(&mut self){
        self.leader = Some(self.get_my_index());//Some(self.my_index);

        let msg = NewLeaderMessage::new(&self.address);
        
        self.do_send_all(&msg);

    }
    pub fn handle_new_leader(&mut self, address:String) -> bool{
        if self.has_leader(){
            println!("[Distributed Manager] Received Leader {} ... But had leader!! Ignore", address); 
            return false;
        }


        if let Some(index) = self.peers_addresses.iter().position(|adr| *adr == address) {
            println!("[Distributed Manager] Received SET NEW Leader {} at {}", address, index); 
            self.leader = Some(index);
            return true;
        }

        println!("[Distributed Manager] Received New Leader {} Not found on registered peers!", address); 
        return false;
    }

    pub fn send_election(&mut self){
        let elect = ElectionMessage::new(&self.address, self.weight);
        self._received_ack = false;
        self.do_send_higher(&elect);
    }

    pub fn reset_leader(&mut self){
        self.leader= None
    }

    pub fn has_leader(&self)->bool{
        self.leader.is_some()
    }

    pub fn is_leader(&self)->bool{
        self.leader.is_some_and(|leader| leader == self.get_my_index())
    }


    pub fn leader_str(&self)-> Option<String>{
        self.leader.map(|leader_ind|{

            if leader_ind == self.get_my_index() {
                return self.address.clone();
            }

            return self.peers_addresses[leader_ind].clone();
        })
    }

}