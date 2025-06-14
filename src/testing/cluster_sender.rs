use actix::prelude::*;

use crate::configs::DistributedNodeSpec;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::redirect::messages::*;
use crate::deserial::event::Event;

use crate::testing::direct_sender::DirectSender;
use crate::deserial::message_sender::MessageSender;

use std::any::type_name;

use serde_json;
fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}



pub type ExternalSenderType = DirectSender;

pub type MessageHandler = Box<dyn Fn(Event)>;//Box<dyn Fn(Event)>;

pub struct ClusterSender {
    //cluster_balancer : Addr<ClusterLoadBalancer>
    handler: MessageHandler
}

fn DEF_HANDLER() -> MessageHandler{
    Box::new(|event: Event| {
        println!("Got new message of type {} :: data {:?}",event.event_type , event.data);
    })
}

//fn DEF_HANDLER(event: Event) {
//    println!("Got new message of type {} :: data {:?}",event.event_type , event.data);
//}


impl ClusterSender {
    pub fn new_mock( handler: MessageHandler)->Self{
        ClusterSender {
            handler: handler
            //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn new(
            cluster_addresses: Vec<DistributedNodeSpec>
        )->Self{
        ClusterSender {
            handler: DEF_HANDLER()
            //cluster_balancer : ClusterLoadBalancer::new(cluster_addresses).start()
        }
    }

    pub fn do_send_any<T: Message + DeserializeOwned + Serialize>(&self, message: T){

        match AnycastMessage::try_from(&message) {
            Ok(data)=>{
                (self.handler)(data.to_event());
            },
            Err(err)=>{
                println!("Failed serialize {}", err);
            }
        }
    }


    pub fn do_send_to<T: Message + DeserializeOwned + Serialize>(&self, addr:&String, message:&T){
        self.get_sender_for_addr(addr).do_send(message);
    }


    pub fn get_sender_for_addr(&self, addr:&String) -> ExternalSenderType {
        println!("SHOULD GET TEST SENDER FOR '{}'", addr);
        DirectSender::new()//(addr.to_string())
    }


}
