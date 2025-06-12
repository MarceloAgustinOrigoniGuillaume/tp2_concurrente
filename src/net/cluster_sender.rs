use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::cluster_load_balancer::*;
use crate::redirect::messages::*;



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
