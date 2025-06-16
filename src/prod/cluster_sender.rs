use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::cluster_load_balancer::*;
use crate::redirect::messages::*;

use crate::deserial::message_sender::MessageSender;
use crate::net::tcp_sender::TcpSender;

pub type ExternalSenderType = TcpSender;

pub struct ClusterSender {
    cluster_balancer: Addr<ClusterLoadBalancer>,
}

impl ClusterSender {
    pub fn new(cluster_addresses: Vec<DistributedNodeSpec>) -> Self {
        ClusterSender {
            cluster_balancer: ClusterLoadBalancer::new(cluster_addresses).start(),
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T) {
        self.cluster_balancer
            .do_send(AnycastMessage::from(&message))
    }

    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(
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
}
