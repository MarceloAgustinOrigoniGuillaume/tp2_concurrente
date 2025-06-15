use crate::deserial::event::Event;

pub trait EventRedirector {
    fn do_send_to_external(&self, address: &String, event:Event);
    fn do_send_any(&self, event: Event);    
}