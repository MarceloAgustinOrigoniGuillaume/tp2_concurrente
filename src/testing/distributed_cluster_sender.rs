use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::messages::*;

use crate::testing::redirect::direct_sender::DirectSender;
use crate::deserial::message_sender::MessageSender;

pub type ExternalSenderType = DirectSender;


pub struct DistributedClusterSender {
    //addresses: Vec<String>,
    //cluster: Addr<ClusterRedirectActor>,
}


impl DistributedClusterSender {

    // For compatability with real classes.
    pub fn from_spec(
            cluster_addresses: Vec<DistributedNodeSpec>
        )->Self{
        DistributedClusterSender {}
    }
    pub fn new(
            cluster_addresses: Vec<String>
        )->Self{
        DistributedClusterSender {}
    }


    // Used on tests..
    pub fn new_mock(
        )->Self{
        DistributedClusterSender {
            //cluster : ClusterRedirectActor::new(cluster_addresses.clone()).start(),
            //addresses: cluster_addresses
        }
    }



    pub fn do_send_all<T: Message + DeserializeOwned + Serialize>(&mut self, message:&T){

        let msg = AnycastMessage::from(message);
        println!("MOCK DO SEND ALL {:?}", msg);
        //self.cluster.do_send(BroadCastMessage::from(message));
    }

    pub fn do_send_higher<T: Message + DeserializeOwned + Serialize>(&mut self, index: usize, message:&T){
        //let mut msg = BroadCastMessage::from(message);
        //msg.skipped = index;
        let msg = AnycastMessage::from(message);
        println!("MOCK DO SEND HIGHER {}, {:?}",index, msg);
        //self.cluster.do_send(msg);
    }

    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(&mut self, index:usize, message:&T){
        let msg = AnycastMessage::from(message);
        println!("MOCK DO SEND TO {}, {:?}",index, msg);
        //self.cluster.do_send(UnicastMessage::from(index, message));
    }


    pub fn recovered(&mut self, index:usize){
        println!("MOCK NOTIFIED RECOVER {}",index);
        //self.cluster.do_send(RecoveredMessage{index});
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
        self.get_sender_for_addr(addr).do_send(message);
    }


    pub fn get_sender_for_addr(&self, addr:&String) -> ExternalSenderType {
        println!("MOCK GET SENDER! For {}",addr);
        DirectSender::new()//(addr.to_string())
        //TcpSender::new(addr.to_string())
    }
}