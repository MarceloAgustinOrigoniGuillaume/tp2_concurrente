//use crate::testing::actor_messages::*;
//use crate::common::signal_messages::*;


use actix::prelude::{Actor, Addr, Handler};

use crate::deserial::resolver::*;

use crate::testing::message_tracker::MessageTracker;
use crate::testing::actor_builder::*;

use crate::repartidor::delivery::DeliveryActor;
use crate::repartidor::messages::*;


pub fn get_simple_delivery_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<DeliveryActor>{
    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<TakeActionFailed>();

    ActorBuilder::new(tracker, resolver)
}
