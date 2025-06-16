use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use crate::deserial::message_sender::serialize_message;
use crate::testing::redirect::direct_sender::DirectSender;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::testing::actor_builder::{DelegateRedirectorType, def_redirector};

use serde_json;
fn _to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}

pub type ExternalSenderType = DirectSender;

pub struct ClusterSender {
    name: String,
    redirector: DelegateRedirectorType,
}

impl ClusterSender {
    pub fn new_mock(name: &String, redirector: DelegateRedirectorType) -> Self {
        ClusterSender {
            redirector: redirector,
            name: name.clone(), //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn new(_cluster_addresses: Vec<DistributedNodeSpec>) -> Self {
        ClusterSender {
            redirector: def_redirector(),
            name: "".to_string(),
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T) {
        match serialize_message(&message) {
            Some(event) => {
                match self.redirector.read() {
                    Ok(redirector) => redirector.do_send_any(&self.name, event),
                    _ => {
                        println!("[Mock Cluster Sender] Failed acquire Read lock at DO SEND ANY");
                    }
                }
                //self.redirector.do_send_any(event);
            }
            None => {}
        }
    }

    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(
        &self,
        addr: &String,
        message: &T,
    ) {
        match serialize_message(message) {
            Some(event) => match self.redirector.read() {
                Ok(redirector) => redirector.do_send_to_external(&self.name, addr, event),
                _ => {
                    println!("[Mock Cluster Sender] Failed acquire Read lock at DO SEND TO");
                }
            },
            None => {}
        }

        //self.get_sender_for_addr(addr).do_send(message);
    }

    pub fn get_sender_for_addr(&self, _addr: &String) -> ExternalSenderType {
        DirectSender::new()
    }

    pub fn on_stop(&self, addr: &String) {
        println!("[CLUSTER SENDER] ACTOR WAS GRACEFULLY STOPPED? {}", addr);
    }
}
