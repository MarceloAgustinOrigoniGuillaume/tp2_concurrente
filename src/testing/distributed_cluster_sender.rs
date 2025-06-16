use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::messages::*;

use crate::testing::actor_tracker_redirector::ActorTrackerRedirector;
use crate::testing::actor_builder::{DelegateRedirectorType, SyncDelegateRedirectorType, DEF_REDIRECTOR,EndNotifierType};


use crate::testing::redirect::direct_sender::DirectSender;
use crate::deserial::message_sender::*;
use crate::deserial::event::Event;


use std::any::type_name;


pub type ExternalSenderType = DirectSender;


pub struct DistributedClusterSender {
    name: String,
    internal_redirector: DelegateRedirectorType,
    external_redirector: DelegateRedirectorType,
    endnotifier: Option<EndNotifierType>,
}


impl DistributedClusterSender {

    // For compatability with real classes.
    pub fn from_spec(
            cluster_addresses: Vec<DistributedNodeSpec>
        )->Self{
        DistributedClusterSender {
            internal_redirector: DEF_REDIRECTOR(),
            external_redirector: DEF_REDIRECTOR(),
            name: "".to_string(),
            endnotifier: None
        }
    }
    pub fn new(
            cluster_addresses: Vec<String>
        )->Self{
        DistributedClusterSender {
            internal_redirector: DEF_REDIRECTOR(),
            external_redirector: DEF_REDIRECTOR(),
            name: "".to_string(),
            endnotifier: None
        }
    }

    // Used on tests..
    pub fn new_mock(name: &String, 
        internal_redirector: DelegateRedirectorType, 
        external_redirector: DelegateRedirectorType,
        endnotifier: Option<EndNotifierType>)->Self{
        DistributedClusterSender {
            internal_redirector: internal_redirector,
            external_redirector: external_redirector,
            name: name.clone(),
            endnotifier: endnotifier
        }
    }


    fn send_internal<T: Message + DeserializeOwned + Serialize,
    K: Fn(SyncDelegateRedirectorType<'_>, Event)
    >(&mut self, message:&T, action: K){
        match serialize_message(message) {
            Some(event)=>{
                match self.internal_redirector.read() {
                    Ok(redirector) =>(action)(redirector, event),
                    _=>{
                        println!("[Mock Cluster Sender] Failed acquire Internal Read lock");
                    }
                }
            },
            None=>{
            }
        }
    }

    fn track_message<K: Fn(SyncDelegateRedirectorType<'_>)>(&mut self, action: K){
        match self.internal_redirector.read() {
            Ok(redirector) =>(action)(redirector),
            _=>{
                println!("[Mock Cluster Sender] Failed acquire Internal Read lock");
            }
        }
    }




    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){

        let name = self.name.clone();
        self.send_internal(message, |redirector, event| redirector.do_send_all(&name,event));
    }

    pub fn do_send_higher<T: Message + DeserializeOwned + Serialize>(&mut self, index: usize, message:&T){
        let name = self.name.clone();
        self.send_internal(message, |redirector, event| redirector.do_send_higher(&name,index, event));
    }

    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(&mut self, index:usize, message:&T){
        let name = self.name.clone();
        self.send_internal(message, |redirector, event| redirector.do_send_to(&name,index, event));
    }


    pub fn recovered(&mut self, index:usize){
        self.track_message(|redirector| redirector.recovered(index));
    }

    pub fn get_index_of(&self, address: &String) -> Option<usize> {
        println!("MOCK GET INDEX OF {}",address);
        None
        //self.addresses.iter().position(|adr| adr == address)
    }

    pub fn get_addr_of(&self, index: usize) -> String {
        println!("MOCK GET ADDR OF {}",index);
        "".to_string()
        //self.addresses[index].clone()
    }

    pub fn addr_len(&self) -> usize {
        println!("MOCK GET ADDR LEN");
        1
        //self.addresses.len()
    }



    pub fn do_send_to_external<T: Message + DeserializeOwned + Serialize>(&self, addr:&String, message:&T){
        match serialize_message(message) {
            Some(event)=>{
                match self.external_redirector.read() {
                    Ok(redirector) =>redirector.do_send_to_external(&self.name,addr, event),
                    _=>{
                        println!("[Mock Cluster Sender] Failed acquire Read lock at DO SEND TO");
                    }
                }
            },
            None=>{
            }
        }
    }


    pub fn get_sender_for_addr(&self, addr:&String) -> ExternalSenderType {
        println!("MOCK GET SENDER! For {}",addr);
        DirectSender::new()//(addr.to_string())
        //TcpSender::new(addr.to_string())
    }


    pub fn on_stop(&mut self, addr:&String){
        println!("[DISTIRBUTED CLUSTER SENDER ] ACTOR WAS GRACEFULLY STOPPED? {}", addr);
        if let Some(sender) = self.endnotifier.take() {
            let _ = sender.send(());
        }

    }

}