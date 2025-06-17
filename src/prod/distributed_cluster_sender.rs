use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::cluster_redirect_actor::*;
use crate::redirect::messages::*;

use crate::deserial::message_sender::MessageSender;
use crate::net::tcp_sender::TcpSender;

pub type ExternalSenderType = TcpSender;

pub struct DistributedClusterSender {
    addresses: Vec<String>,
    cluster: Addr<ClusterRedirectActor>,
}

impl DistributedClusterSender {
    pub fn from_spec(cluster_addresses: Vec<DistributedNodeSpec>) -> Self {
        DistributedClusterSender {
            addresses: cluster_addresses
                .iter()
                .map(|itm| itm.ip.clone())
                .collect::<Vec<_>>(),
            cluster: ClusterRedirectActor::from_spec(cluster_addresses).start(),
        }
    }

    pub fn new(cluster_addresses: Vec<String>) -> Self {
        DistributedClusterSender {
            cluster: ClusterRedirectActor::new(cluster_addresses.clone()).start(),
            addresses: cluster_addresses,
        }
    }

    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&mut self, message: &T) {
        self.cluster.do_send(BroadCastMessage::from(message));
    }

    pub fn do_send_higher<T: Message + DeserializeOwned + Serialize>(
        &mut self,
        index: usize,
        message: &T,
    ) {
        let mut msg = BroadCastMessage::from(message);
        msg.skipped = index;
        self.cluster.do_send(msg);
    }

    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(
        &mut self,
        index: usize,
        message: &T,
    ) {
        self.cluster.do_send(UnicastMessage::from(index, message));
    }

    pub fn recovered(&mut self, index: usize) {
        self.cluster.do_send(RecoveredMessage { index });
    }

    pub fn get_index_of(&self, address: &String) -> Option<usize> {
        self.addresses.iter().position(|adr| adr == address)
    }

    pub fn get_addr_of(&self, index: usize) -> String {
        self.addresses[index].clone()
    }

    pub fn addr_len(&self) -> usize {
        self.addresses.len()
    }

    pub fn do_send_to_external<T: Message + DeserializeOwned + Serialize>(
        &self,
        addr: &String,
        message: &T,
    ) {
        self.get_sender_for_addr(addr).do_send(message);
    }

    pub fn get_sender_for_addr(&self, addr: &String) -> ExternalSenderType {
        TcpSender::new(addr.to_string())
    }

    pub fn on_stop(&self, addr: &String) {
        println!("ACTOR WAS GRACEFULLY STOPPED {}", addr);
    }

    /*
    pub fn recovered_address(&mut self, address: &String){
        if let Some(index) = self.get_index_of(address) {
            self.recovered(index);
        }
    }

    */
}
