use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::messages::*;

use crate::testing::direct_sender::DirectSender;
use crate::deserial::event_sender::EventSender;

pub type ExternalSenderType = DirectSender;



pub struct ClusterSender {
    //cluster_balancer : Addr<ClusterLoadBalancer>
}


impl ClusterSender {
    pub fn new(
            cluster_addresses: Vec<DistributedNodeSpec>
        )->Self{
        ClusterSender {
            //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T){
        let msg = AnycastMessage::from(&message);
        println!("DO SEND ANY {:?}", msg);
        //self.cluster_balancer.do_send()
    }


    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(&self, addr:&String, message:&T){
        self.get_sender_for_addr(addr).do_send(message);
    }


    pub fn get_sender_for_addr(&self, addr:&String) -> ExternalSenderType {
        println!("SHOULD GET TEST SENDER FOR '{}'", addr);
        DirectSender::new()//(addr.to_string())
    }


}
