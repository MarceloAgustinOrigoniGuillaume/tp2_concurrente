use actix::prelude::*;

use crate::wrappers::distributed_cluster_sender::*;

use crate::common::distributed_messages::*;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::configs::DistributedNodeSpec;

pub struct DistributedManager {
    sender: DistributedClusterSender,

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
    pub fn new(node: &DistributedNodeSpec, index: usize, sender: DistributedClusterSender) -> Self {
        DistributedManager {
            sender: sender,
            address: node.ip.clone(),
            weight: node.weight,
            leader: None,
            my_index: index,
            _received_ack: true,
            missed_hearbeats: 0,
        }
    }

    // Send methods
    pub fn do_send_to_external<T: Message + DeserializeOwned + Serialize>(
        &self,
        addr: &String,
        message: &T,
    ) {
        self.sender.do_send_to_external(addr, message);
    }

    pub fn do_send_to_internal<T: Message + DeserializeOwned + Serialize>(
        &mut self,
        addr: &String,
        message: &T,
    ) {
        if let Some(index) = self.sender.get_index_of(addr) {
            self.sender.do_send_to(index, message);
        } else {
            println!(
                "[DistributedManager] Error: Internal send, was to non registered address {}",
                addr
            );
        }
    }

    pub fn get_sender_for_addr(&self, addr: &String) -> ExternalSenderType {
        self.sender.get_sender_for_addr(addr)
    }

    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&mut self, message: &T) {
        self.sender.do_send_all(message);
    }

    pub fn do_send_higher<T: Message + DeserializeOwned + Serialize>(&mut self, message: &T) {
        self.sender.do_send_higher(self.my_index, message);
    }

    fn do_send_to<T: Message + DeserializeOwned + Serialize>(&mut self, index: usize, message: &T) {
        self.sender.do_send_to(index, message);
    }

    pub fn do_send_leader<T: Message + DeserializeOwned + Serialize>(&mut self, message: &T) {
        if let Some(leader_ind) = self.leader {
            if leader_ind == self.get_my_index() {
                // No deberia pasar!!
                return;
            }

            self.do_send_to(leader_ind, message);
        }
    }

    pub fn registered_node(&mut self, address: &String) {
        if let Some(index) = self.sender.get_index_of(address) {
            self.sender.recovered(index);
        }
    }

    fn get_my_index(&self) -> usize {
        self.sender.addr_len()
    }

    pub fn handle_heartbeat(&mut self, msg: &LeaderHearbeat) {
        if self.leader.is_none() {
            println!(
                "[Distributed Manager] Before Actual start, received leader heartbeat from {}",
                msg.address
            );
            return;
        }

        self.missed_hearbeats = 0;
    }
    pub fn missed_heartbeat(&mut self) -> usize {
        self.missed_hearbeats += 1;
        self.missed_hearbeats
    }

    pub fn handle_election(&mut self, msg: &ElectionMessage) {
        if self.weight < msg.number {
            println!(
                "[Distributed Manager] Received ElectionMessage weight: {} vs mine {}, not ACK",
                msg.number, self.weight
            );
            //self._received_ack = false; // Por las dudas tomalo como un ack. Que lo es a final
            return;
        }

        if let Some(index) = self.sender.get_index_of(&msg.address) {
            println!(
                "[Distributed Manager] Received ElectionMessage SEND ACK TO {} with {} vs mine {}",
                msg.address, msg.number, self.weight
            );

            self.do_send_to(index, &AckMessage::new(self.weight));
        } else {
            println!(
                "[Distributed Manager] Received Election from {} .. Not found on registered peers!",
                msg.address
            );
        }
    }

    pub fn received_ack(&self) -> bool {
        self._received_ack
    }

    pub fn handle_ack(&mut self, _msg: &AckMessage) {
        println!("[Distributed Manager] Received ACK message");
        self._received_ack = true;
    }
    pub fn send_heartbeat(&mut self) {
        let msg = LeaderHearbeat::new(&self.address);

        self.do_send_all(&msg);
    }

    pub fn set_self_leader(&mut self) {
        self.leader = Some(self.get_my_index()); //Some(self.my_index);

        let msg = NewLeaderMessage::new(&self.address);

        self.do_send_all(&msg);
    }
    pub fn handle_new_leader(&mut self, address: String) -> bool {
        if self.has_leader() {
            println!(
                "[Distributed Manager] Received Leader {} ... But had leader!! Ignore",
                address
            );
            return false;
        }

        if let Some(index) = self.sender.get_index_of(&address) {
            println!(
                "[Distributed Manager] Received SET NEW Leader {} at {}",
                address, index
            );
            self.leader = Some(index);
            return true;
        }

        println!(
            "[Distributed Manager] Received New Leader {} Not found on registered peers!",
            address
        );
        false
    }

    pub fn send_election(&mut self) {
        let elect = ElectionMessage::new(&self.address, self.weight);
        self._received_ack = false;
        self.do_send_higher(&elect);
    }

    pub fn reset_leader(&mut self) {
        self.leader = None
    }

    pub fn has_leader(&self) -> bool {
        self.leader.is_some()
    }

    pub fn is_leader(&self) -> bool {
        self.leader
            .is_some_and(|leader| leader == self.get_my_index())
    }

    pub fn leader_str(&self) -> Option<String> {
        self.leader.map(|leader_ind| {
            if leader_ind == self.get_my_index() {
                return self.address.clone();
            }

            self.sender.get_addr_of(leader_ind)
        })
    }

    pub fn notify_stop(&mut self) {
        self.sender.on_stop(&self.address);
    }
}
