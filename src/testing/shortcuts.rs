//use crate::testing::actor_messages::*;
//use crate::common::signal_messages::*;


use actix::prelude::{Actor, Addr, Handler};

use crate::deserial::resolver::*;

use crate::testing::message_tracker::MessageTracker;
use crate::testing::actor_builder::*;

use crate::repartidor::delivery::DeliveryActor;
use crate::repartidor::coordinator::DeliveryCoordinator;

use crate::repartidor::messages::*;
use crate::repartidor::sync_messages::*;
use crate::common::distributed_messages::*;


pub fn get_simple_delivery_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<DeliveryActor>{
    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<PreviousDeliveryState>();
    resolver.add_message::<ListActiveOrders>();
    resolver.add_message::<TakeActionSuccess>();
    resolver.add_message::<TakeActionFailed>();

    // When leader assumes its disconnected tries to check wether it responds.
    resolver.add_message::<DeliveryAliveCheck>();
    resolver.add_message::<NotifyPendingOrder>();


    ActorBuilder::new(tracker, resolver)
}

pub fn get_simple_coordinator_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<DeliveryCoordinator>{
    let mut resolver = ResolverBuilder::new();

    // Initialize
    resolver.add_message::<CoordinatorJoinState>();

    // Leader election
    resolver.add_message::<TakeOrder>();
    resolver.add_message::<ElectionMessage>();
    resolver.add_message::<AckMessage>();
    resolver.add_message::<NewLeaderMessage>();
    resolver.add_message::<LeaderHearbeat>();

    // Forwarding
    resolver.add_message::<ForwardNewDelivery>();
    resolver.add_message::<ForwardNewOrder>();
    resolver.add_message::<ForwardTakeOrder>();
    resolver.add_message::<ForwardFinishedOrder>();
    
    resolver.add_message::<NotifyTakenOrder>();
    resolver.add_message::<NotifyDeliveryWasRemoved>();
    

    // Check alive deliveries /notify 
    resolver.add_message::<DeliveryAliveResponse>();

    // Coordinator specific

    
    resolver.add_message::<DispatchOrder>();
    resolver.add_message::<RegisterDelivery>();
    resolver.add_message::<RegisterDistributedNode>();
    resolver.add_message::<NotifyFinishOrder>();
    resolver.add_message::<AskCurrentOrders>();

    ActorBuilder::new(tracker, resolver)
}
