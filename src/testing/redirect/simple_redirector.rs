use crate::deserial::event::Event;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::testing::redirect::cluster_event_redirector::ClusterEventRedirector;
use crate::testing::redirect::event_redirector::EventRedirector;
use crate::testing::redirect::redirector_all::RedirectorAll;

pub struct SimpleRedirector;

impl SimpleRedirector {
    pub fn new() -> Self {
        SimpleRedirector {}
    }
}

impl RedirectorAll for SimpleRedirector {}

impl EventRedirector for SimpleRedirector {
    fn do_send_to_external(&self, src: &String, target: &String, event: Event) {
        println!(
            "[Simple Redirector] GOT DO SEND EXTERNAL {} Event Type:: {}",
            target, event.event_type
        );
    }
    fn do_send_any(&self, src: &String, event: Event) {
        println!(
            "[Simple Redirector] GOT DO SEND ANY Event Type:: {}",
            event.event_type
        );
    }
}

impl ClusterEventRedirector for SimpleRedirector {
    fn do_send_to(&self, src: &String, index: usize, event: Event) {
        println!(
            "[Simple Redirector] GOT DO SEND TO {} Event Type:: {}",
            index, event.event_type
        );
    }

    fn do_send_all(&self, src: &String, event: Event) {
        println!(
            "[Simple Redirector] GOT DO SEND ALL Event Type:: {}",
            event.event_type
        );
    }

    fn do_send_higher(&self, src: &String, index: usize, event: Event) {
        println!(
            "[Simple Redirector] GOT DO SEND HIGHER {} Event Type:: {}",
            index, event.event_type
        );
    }

    fn recovered(&self, index: usize) {
        println!("[Simple Redirector] GOT RECOVERED {}", index);
    }

    fn get_index_of(&self, address: &String) -> Option<usize> {
        println!("[Simple Redirector] GET INDEX OF {}", address);
        None
    }

    fn get_addr_of(&self, index: usize) -> String {
        println!("[Simple Redirector] GET ADDR OF {}", index);
        "".to_string()
    }

    fn addr_len(&self) -> usize {
        println!("[Simple Redirector] GET ADDR LEN");
        0
    }
}
