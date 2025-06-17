//use crate::testing::actor_messages::*;
//use crate::common::signal_messages::*;

use actix::prelude::{Actor, Addr};

use crate::wrappers::cluster_sender;
use crate::wrappers::distributed_cluster_sender::DistributedClusterSender;

use crate::common::distributed_manager::DistributedManager;
use crate::configs::DistributedNodeSpec;
use crate::deserial::resolver::*;

use crate::testing::actor_builder::*;
use crate::testing::message_tracker::MessageTracker;

use crate::repartidor::coordinator::DeliveryCoordinator;
use crate::repartidor::delivery::DeliveryActor;

use crate::actors::comensal::Comensal;
use crate::common::distributed_messages::*;
use crate::repartidor::messages::*;
use crate::repartidor::sync_messages::*;

///
/// DeliveryActor Builder creation
///
pub fn get_simple_delivery_builder(tracker: Addr<MessageTracker>) -> ActorBuilder<DeliveryActor> {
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

///
/// DeliveryActor creation
///

pub fn recreate_delivery(
    index: usize,
    actor: &mut NamedActor<DeliveryActor>,
    builder: &mut ActorBuilder<DeliveryActor>,
    builder_coordinators: &mut ActorBuilder<DeliveryCoordinator>,
) -> Result<(), bool> {
    let coordinator_redirector = builder_coordinators.clone_redirector();
    let name = actor.name.clone();
    let pos: i32 = index.try_into().unwrap();

    builder.recreate_actor(actor, |endnotifier| {
        let sender = cluster_sender::ClusterSender::new_mock(
            &name,
            coordinator_redirector.clone(),
            Some(endnotifier),
        );
        DeliveryActor::new(&name, (pos, pos), sender).start()
    })
}

pub fn generate_delivery_actors(
    delivery_names: &Vec<String>,
    builder: &mut ActorBuilder<DeliveryActor>,
    builder_coordinators: &mut ActorBuilder<DeliveryCoordinator>,
) -> Result<Vec<NamedActor<DeliveryActor>>, bool> {
    let coordinator_redirector = builder_coordinators.clone_redirector();

    builder.gen_actors_str(
        |index, name, endnotifier| {
            let sender = cluster_sender::ClusterSender::new_mock(
                &name,
                coordinator_redirector.clone(),
                Some(endnotifier),
            );
            let pos: i32 = index.try_into().unwrap();
            DeliveryActor::new(&name, (pos, pos), sender).start()
        },
        delivery_names,
    )
}

pub fn generate_n_delivery_actors(
    count: usize,
    builder: &mut ActorBuilder<DeliveryActor>,
    builder_coordinators: &mut ActorBuilder<DeliveryCoordinator>,
) -> Result<Vec<NamedActor<DeliveryActor>>, bool> {
    let mut names = vec![];

    for i in 1..(count + 1) {
        names.push(format!("DeliveryActor-{}", i));
    }

    generate_delivery_actors(&names, builder, builder_coordinators)
}

///
/// Delivery Coordinator Builder Creation
///

pub fn get_simple_coordinator_builder(
    tracker: Addr<MessageTracker>,
) -> ActorBuilder<DeliveryCoordinator> {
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

///
/// DeliveryActor creation
///

pub fn generate_coordinator_delivery_actors(
    coordinator_names: &Vec<String>,
    builder: &mut ActorBuilder<DeliveryCoordinator>,
    builder_deliveries: &mut ActorBuilder<DeliveryActor>,
    builder_comensals: &mut ActorBuilder<Comensal>,
) -> Result<Vec<NamedActor<DeliveryCoordinator>>, bool> {
    let coordinator_redirector = builder.clone_redirector();
    let delivery_redirector = builder_deliveries.clone_redirector();
    let comensal_redirector = builder_comensals.clone_redirector();

    builder.gen_actors_str(
        |index, name, endnotifier| {
            // internal redirector for leader first, then a target for answering.
            let sender = DistributedClusterSender::new_mock(
                &name,
                coordinator_redirector.clone(),
                delivery_redirector.clone(),
                Some(endnotifier),
            );

            let sender_comensals =
                cluster_sender::ClusterSender::new_mock(&name, comensal_redirector.clone(), None);

            let _pos: i32 = index.try_into().unwrap();

            DeliveryCoordinator::new(
                DistributedManager::new(
                    &DistributedNodeSpec {
                        ip: name.clone(),
                        weight: index,
                    },
                    index,
                    sender,
                ),
                sender_comensals,
            )
            .start()
        },
        coordinator_names,
    )
}

pub fn generate_n_coordinator_delivery_actors(
    count: usize,
    builder: &mut ActorBuilder<DeliveryCoordinator>,
    builder_deliveries: &mut ActorBuilder<DeliveryActor>,
    builder_comensals: &mut ActorBuilder<Comensal>,
) -> Result<Vec<NamedActor<DeliveryCoordinator>>, bool> {
    let mut coordinator_names = vec![];

    for i in 1..(count + 1) {
        coordinator_names.push(format!("CoordinatorDelivery-{}", i));
    }

    generate_coordinator_delivery_actors(
        &coordinator_names,
        builder,
        builder_deliveries,
        builder_comensals,
    )
}
