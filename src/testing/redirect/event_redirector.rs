use crate::deserial::event::Event;

pub trait EventRedirector {
    fn do_send_to_external(&self, src: &String,address: &String, event:Event);
    fn do_send_any(&self, src: &String, event: Event);    
}