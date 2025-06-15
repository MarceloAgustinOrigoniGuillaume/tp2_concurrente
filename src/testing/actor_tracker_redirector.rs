use actix::prelude::{Actor, Addr};

use crate::deserial::event::Event;
use std::collections::HashMap;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::testing::redirect::event_redirector::EventRedirector;
use crate::testing::redirect::cluster_event_redirector::ClusterEventRedirector;
use crate::testing::redirect::redirector_all::RedirectorAll;

use crate::redirect::messages::*;

use crate::deserial::resolver::*;



use crate::testing::message_tracker::MessageTracker;
use crate::testing::actor_messages::*;


//const BROADCAST_TYPE: String = BroadCastMessage::name_type();
//UnicastMessage::name_type()
//AnycastMessage::name_type()


pub struct ActorTrackerRedirector<T: Actor>{
    target: Addr<MessageTracker>,
    external_actors: HashMap<String, Addr<T>>,
    resolver: ResolverBuilder<T>,
}


impl<T> ActorTrackerRedirector<T>
where T: Actor
 {
    pub fn new(target: Addr<MessageTracker>) -> Self {
        ActorTrackerRedirector { 
            target: target,
            external_actors: HashMap::new(),
            resolver: ResolverBuilder::new()
        }                
    }

    pub fn with(target: Addr<MessageTracker>, resolver: ResolverBuilder<T>) -> Self {
        ActorTrackerRedirector { 
            target: target,
            external_actors: HashMap::new(),
            resolver: resolver
        }                
    }


    pub fn add_external(&mut self, key: String, target: Addr<T>){
        self.external_actors.insert(key, target);
    }

    fn send_to_target(&self, target: &Addr<T>, event: Event){
        match self.resolver.resolve(event.event_type.clone()) {

            Some(handler)=>{
                handler(target.clone(), event.data);
            },
            None => println!("[Message Tracker Redirect] Received not supported event {:?}", event.event_type)
        }        
    }

}


impl<T> RedirectorAll for ActorTrackerRedirector<T>
where T: Actor {

}


impl<T> EventRedirector for ActorTrackerRedirector<T>
where T: Actor {
    fn do_send_to_external(&self, target: &String, event: Event){
        println!("[Message Tracker Redirect] GOT DO SEND EXTERNAL {} Event Type:: {}", target, event.event_type);

        //

        match self.external_actors.get(target) {
            Some(redirector) => {
                println!("[Message Tracker Redirect] GOT A REDIRECTOR");
                self.send_to_target(redirector, event);
            },
            None => {
                println!("[Message Tracker Redirect] Undefined redirector for {} ", target);
            }
        }

    }
    fn do_send_any(&self, event: Event){
        println!("[Message Tracker Redirect] GOT DO SEND ANY Event Type:: {}", event.event_type);
        self.target.do_send( EventMessage {
            transmission_type: AnycastMessage::name_type(),
            event:event
        });
    }

}

impl<T> ClusterEventRedirector for ActorTrackerRedirector<T>
where T: Actor {

    fn do_send_to(&self, index:usize, event:Event){
        println!("[Message Tracker Redirect] GOT DO SEND TO {} Event Type:: {}", index, event.event_type);
        //BroadCastMessage::name_type()
        
        self.target.do_send( EventMessage {
            transmission_type: UnicastMessage::name_type(),
            event:event
        });
    }


    fn do_send_all(&self, event: Event){
        println!("[Message Tracker Redirect] GOT DO SEND ALL Event Type:: {}", event.event_type);
        self.target.do_send( EventMessage {
            transmission_type: BroadCastMessage::name_type(),
            event:event
        });

    }

    fn do_send_higher(&self, index: usize, event:Event){
        println!("[Message Tracker Redirect] GOT DO SEND HIGHER {} Event Type:: {}",index, event.event_type);
        self.target.do_send( EventMessage {
            transmission_type: BroadCastMessage::name_type(),
            event:event
        });
    }

    
    fn recovered(&self, index:usize){
        println!("[Message Tracker Redirect] GOT RECOVERED {}", index);
    }

    fn get_index_of(&self, address: &String) -> Option<usize>{
        println!("[Message Tracker Redirect] GET INDEX OF {}", address);        
        None
    }

    fn get_addr_of(&self, index: usize) -> String {
        println!("[Message Tracker Redirect] GET ADDR OF {}", index);        
        "".to_string()
    }

    fn addr_len(&self) -> usize {
        println!("[Message Tracker Redirect] GET ADDR LEN");        
        0
    }
}