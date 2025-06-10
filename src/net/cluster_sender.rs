use actix::prelude::*;

use serde_json;
use crate::common::event::Event;
use crate::common::cluster_load_balancer::*;
use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;



pub struct ClusterSender {
    cluster_balancer : Addr<ClusterLoadBalancer>
}


impl ClusterSender {
    pub fn new(cluster_addresses: Vec<DistributedNodeSpec>)->Self{
        ClusterSender {
            cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T){
        self.cluster_balancer.do_send(AnycastMessage::from(&message))
    }
}
