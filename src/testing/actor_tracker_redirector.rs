use actix::prelude::{Actor, Addr};

use crate::deserial::event::Event;
use std::collections::HashMap;

use crate::testing::redirect::cluster_event_redirector::ClusterEventRedirector;
use crate::testing::redirect::event_redirector::EventRedirector;
use crate::testing::redirect::redirector_all::RedirectorAll;

use crate::redirect::messages::*;

use crate::deserial::resolver::*;

use rand::prelude::SliceRandom;
use rand::thread_rng;

use crate::testing::actor_messages::*;
use crate::testing::message_tracker::MessageTracker;

//const BROADCAST_TYPE: String = BroadCastMessage::name_type();
//UnicastMessage::name_type()
//AnycastMessage::name_type()

pub struct ActorTrackerRedirector<T: Actor> {
    tracker: Addr<MessageTracker>,
    targets: HashMap<String, Addr<T>>,
    addresses: Vec<String>,
    resolver: ResolverBuilder<T>,
}

impl<T> ActorTrackerRedirector<T>
where
    T: Actor,
{
    pub fn new(tracker: Addr<MessageTracker>) -> Self {
        ActorTrackerRedirector {
            tracker: tracker,
            targets: HashMap::new(),
            resolver: ResolverBuilder::new(),
            addresses: Vec::new(),
        }
    }

    pub fn with(tracker: Addr<MessageTracker>, resolver: ResolverBuilder<T>) -> Self {
        ActorTrackerRedirector {
            tracker: tracker,
            targets: HashMap::new(),
            resolver: resolver,
            addresses: Vec::new(),
        }
    }

    pub fn add_external(&mut self, key: String, target: Addr<T>) {
        if self.targets.insert(key.clone(), target).is_none() {
            self.addresses.push(key);
        }
    }

    fn send_to_target(&self, target: &Addr<T>, event: &Event) {
        match self.resolver.resolve(event.event_type.clone()) {
            Some(handler) => {
                handler(target.clone(), event.data.clone());
            }
            None => println!(
                "[Message Tracker Redirect] Received not supported event {:?}",
                event.event_type
            ),
        }
    }

    fn with_target_from<K: Fn(&Addr<T>)>(&self, target: &String, action: K) {
        match self.targets.get(target) {
            Some(redirector) => {
                action(redirector);
            }
            None => {
                println!(
                    "[Message Tracker Redirect] Undefined redirector for {} ",
                    target
                );
            }
        }
    }

    fn send_to_any(&self, event: &Event) {
        if let Some(target) = self.addresses.choose(&mut thread_rng()) {
            self.with_target_from(&target, |redirector| {
                #[cfg(feature = "test-verbose")]        
                println!("[Message Tracker Redirect] SEND TO ANY {}", target);
                self.send_to_target(redirector, event)
            });
        }
    }

    fn send_to_index(&self, index: usize, event: &Event) {
        if index >= self.addresses.len() {
            println!(
                "[MessageTracker Redirect] Invalid index for redirect {}",
                index
            );
            return;
        }

        self.with_target_from(&self.addresses[index], |redirector| {
            #[cfg(feature = "test-verbose")]        
            println!("[Message Tracker Redirect] SEND TO INDEX {}", index);
            self.send_to_target(redirector, event)
        });
    }

    fn send_to_all(&self,src:&String, index: usize, event: &Event) {
        for target in self.addresses.iter().skip(index).filter(|itm| *itm != src) {
            self.with_target_from(target, |redirector| {
                #[cfg(feature = "test-verbose")]        
                println!("[Message Tracker Redirect] SEND TO INDEX {}", target);
                self.send_to_target(redirector, event)
            });
        }
    }
}

impl<T> RedirectorAll for ActorTrackerRedirector<T> where T: Actor {}

impl<T> EventRedirector for ActorTrackerRedirector<T>
where
    T: Actor,
{
    fn do_send_to_external(&self, src: &String, target: &String, event: Event) {

        #[cfg(feature = "test-verbose")]        
        println!(
            "[Message Tracker Redirect] GOT DO SEND EXTERNAL {} Event Type:: {}",
            target, event.event_type
        );
        self.with_target_from(target, |redirector| {
            #[cfg(feature = "test-verbose")]        
            println!("[Message Tracker Redirect] SEND TO EXTERNAL {}", target);
            self.send_to_target(redirector, &event);
        });

        self.tracker.do_send(EventValidator::new(
            event,
            src.to_string(),
            EventValidator::name_target(target),
        ));
    }
    fn do_send_any(&self, src: &String, event: Event) {
        #[cfg(feature = "test-verbose")]                
        println!(
            "[Message Tracker Redirect] GOT DO SEND ANY Event Type:: {}",
            event.event_type
        );
        self.send_to_any(&event);
        self.tracker.do_send(EventValidator::from::<AnycastMessage>(
            event,
            src.to_string(),
        ));
    }
}

impl<T> ClusterEventRedirector for ActorTrackerRedirector<T>
where
    T: Actor,
{
    fn do_send_to(&self, src: &String, index: usize, event: Event) {
        #[cfg(feature = "test-verbose")]                
        println!(
            "[Message Tracker Redirect] GOT DO SEND TO {} Event Type:: {}",
            index, event.event_type
        );
        //BroadCastMessage::name_type()
        self.send_to_index(index, &event);

        self.tracker.do_send(EventValidator::new(
            event,
            src.to_string(),
            UnicastMessage::name_type(index),
        ));
    }

    fn do_send_all(&self, src: &String, event: Event) {

        #[cfg(feature = "test-verbose")]        
        println!(
            "[Message Tracker Redirect] GOT DO SEND ALL Event Type:: {}",
            event.event_type
        );
        self.send_to_all(src, 0, &event);

        self.tracker
            .do_send(EventValidator::from::<BroadCastMessage>(
                event,
                src.to_string(),
            ));
    }

    fn do_send_higher(&self, src: &String, index: usize, event: Event) {
        #[cfg(feature = "test-verbose")]        
        println!(
            "[Message Tracker Redirect] GOT DO SEND HIGHER {} Event Type:: {}",
            index, event.event_type
        );

        // Index passed is the actor themselves.. on prod you remove yourself from targets.. here you dont. So +1
        self.send_to_all(src, index+1, &event);
        self.tracker.do_send(EventValidator::new(
            event,
            src.to_string(),
            BroadCastMessage::name_type(index),
        ));
    }

    fn recovered(&self, index: usize) {
        println!("[Message Tracker Redirect] GOT RECOVERED {}", index);
    }

    fn get_index_of(&self, address: &String) -> Option<usize> {
        #[cfg(feature = "test-verbose")]        
        println!("[Message Tracker Redirect] GET INDEX OF {}", address);
        self.addresses.iter().position(|adr| adr == address)
    }

    fn get_addr_of(&self, index: usize) -> String {
        #[cfg(feature = "test-verbose")]        
        println!("[Message Tracker Redirect] GET ADDR OF {}", index);
        self.addresses[index].clone()
    }

    fn addr_len(&self) -> usize {
        #[cfg(feature = "test-verbose")]        
        println!("[Message Tracker Redirect] GET ADDR LEN");
        self.addresses.len()
    }
}
