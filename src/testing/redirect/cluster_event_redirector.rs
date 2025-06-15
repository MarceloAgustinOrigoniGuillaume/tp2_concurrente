use crate::deserial::event::Event;

pub trait ClusterEventRedirector {

    //fn do_send_to_external(&self, address: &String, event:Event);

    fn do_send_to(&self, index:usize, event:Event);


    fn do_send_all(&self, event: Event);

    fn do_send_higher(&self, index: usize, event:Event);

    
    fn recovered(&self, index:usize);

    fn get_index_of(&self, address: &String) -> Option<usize>;

    fn get_addr_of(&self, index: usize) -> String;

    fn addr_len(&self) -> usize;
}