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

use crate::testing::actor_tracker_redirector::ActorTrackerRedirector;
use crate::testing::actor_builder::{DelegateRedirectorType, DEF_REDIRECTOR, EndNotifierType};



use std::any::type_name;



use serde_json;
fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}



pub type ExternalSenderType = DirectSender;

pub struct ClusterSender {
    name: String,
    redirector: DelegateRedirectorType,
    endnotifier: Option<EndNotifierType>
}

impl ClusterSender {
    pub fn new_simple_mock(name: &String, endnotifier: Option<EndNotifierType>)->Self{
        ClusterSender {
            redirector: DEF_REDIRECTOR(),
            name: name.clone(),
            endnotifier: endnotifier
        }
    }


    pub fn new_mock(name: &String,redirector: DelegateRedirectorType, endnotifier: Option<EndNotifierType>)->Self{
        ClusterSender {
            redirector: redirector,
            name: name.clone(),
            endnotifier: endnotifier
            //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn new(
            cluster_addresses: Vec<DistributedNodeSpec>
        )->Self{
        ClusterSender {
            redirector: DEF_REDIRECTOR(),
            name: "".to_string(),
            endnotifier: None
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T){


        match serialize_message(&message) {
            Some(event)=>{
                match self.redirector.read() {
                    Ok(redirector) =>redirector.do_send_any(&self.name,event),
                    _=>{
                        println!("[Mock Cluster Sender] Failed acquire Read lock at DO SEND ANY");
                    }
                }
                //self.redirector.do_send_any(event);
            },
            None=>{
            }
        }
    }


    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(&self, addr:&String, message:&T){
        
        match serialize_message(message) {
            Some(event)=>{
                match self.redirector.read() {
                    Ok(redirector) =>redirector.do_send_to_external(&self.name, addr, event),
                    _=>{
                        println!("[Mock Cluster Sender] Failed acquire Read lock at DO SEND TO");
                    }
                }
            },
            None=>{
            }
        }

        //self.get_sender_for_addr(addr).do_send(message);
    }

    pub fn get_sender_for_addr(&self, addr:&String) -> ExternalSenderType {
        DirectSender::new()
    }

    pub fn on_stop(&mut self, addr:&String){
        println!("[CLUSTER SENDER] ACTOR WAS GRACEFULLY STOPPED? {}", addr);
        if let Some(sender) = self.endnotifier.take() {
            let _ = sender.send(());
        }        
    }
}
