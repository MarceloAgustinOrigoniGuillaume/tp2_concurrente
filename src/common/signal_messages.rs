use actix::prelude::Message;

#[derive(Message)]
#[rtype(result = "()")]
pub struct StartActor {
    pub testing: bool, // If testing for example, coordinator delivery wont sleep as much initially
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct StopActor;
