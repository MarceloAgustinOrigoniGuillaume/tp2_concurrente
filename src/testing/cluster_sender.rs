use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::messages::*;
use crate::deserial::event::Event;

use crate::testing::redirect::delegate_sender::*;
use crate::testing::redirect::direct_sender::DirectSender;
//use crate::testing::redirect::event_redirector::EventRedirector;
use crate::testing::redirect::simple_redirector::SimpleRedirector;

//use crate::deserial::message_sender::MessageSender;
use crate::deserial::message_sender::*;



use std::any::type_name;



use serde_json;
fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}



pub type ExternalSenderType = DirectSender;

pub struct ClusterSender {
    redirector: DelegateEventRedirector
}

fn DEF_HANDLER() -> DelegateEventRedirector {
    Box::new(SimpleRedirector::new())
}

impl ClusterSender {
    pub fn new_mock( redirector: DelegateEventRedirector)->Self{
        ClusterSender {
            redirector: redirector
            //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn new(
            cluster_addresses: Vec<DistributedNodeSpec>
        )->Self{
        ClusterSender {
            redirector: DEF_HANDLER()
            //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T){


        match serialize_message(&message) {
            Some(event)=>{
                self.redirector.do_send_any(event);
            },
            None=>{
            }
        }
    }


    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(&self, addr:&String, message:&T){
        
        match serialize_message(message) {
            Some(event)=>{
                self.redirector.do_send_to_external(addr, event);
            },
            None=>{
            }
        }

        //self.get_sender_for_addr(addr).do_send(message);
    }

    pub fn get_sender_for_addr(&self, addr:&String) -> ExternalSenderType {
        DirectSender::new()
    }


}
