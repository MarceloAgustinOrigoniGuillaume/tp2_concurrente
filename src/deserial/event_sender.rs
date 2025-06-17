use async_trait::async_trait;

use crate::deserial::event::Event;

#[async_trait]
pub trait EventSender {
    async fn send_event<'a>(&'a mut self, event: Event);
    fn do_send_event(&mut self, event: Event);
}
