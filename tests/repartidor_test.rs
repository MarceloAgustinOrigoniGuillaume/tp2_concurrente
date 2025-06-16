//use pedidos_rust::json_compare;
use actix::prelude::*;

//use pedidos_rust::deserial::event::Event;
//use pedidos_rust::wrappers::cluster_sender;
//use pedidos_rust::wrappers::distributed_cluster_sender::DistributedClusterSender;
//use pedidos_rust::configs::DistributedNodeSpec;
//use pedidos_rust::deserial::resolver::*;
//use pedidos_rust::testing::actor_messages::*;

use pedidos_rust::testing::actor_builder::*;

use pedidos_rust::testing::message_tracker::MessageTracker;
use pedidos_rust::testing::shortcuts::repartidor::*;

use pedidos_rust::repartidor::coordinator::{
    DeliveryCoordinator, TIMEOUT_ELECTION, TIMEOUT_MESSAGE_TESTING,
};
use pedidos_rust::repartidor::delivery::DeliveryActor;

use pedidos_rust::testing::message_validator::MessageValidator;

use pedidos_rust::common::distributed_messages::*;
use pedidos_rust::redirect::messages::*;
use pedidos_rust::repartidor::messages::*;
use pedidos_rust::repartidor::sync_messages::*;

#[actix_rt::test]
async fn test_simple_delivery_initialization_tracks_messages() {
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone());

    let delivery_actors =
        generate_n_delivery_actors(2, &mut delivery_builder, &mut coordinator_builder).unwrap();

    ActorBuilder::<DeliveryActor>::start_actors_sequentially(&delivery_actors).await;

    let validator = delivery_builder.get_messages().await;

    assert_eq!(
        validator.len(),
        2,
        "Messages sent were 2, since both deliveries inited"
    );
}

#[actix_rt::test]
async fn test_simple_mock_send_message_to_actor() {
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone());

    let deliveries =
        generate_n_delivery_actors(2, &mut delivery_builder, &mut coordinator_builder).unwrap();

    ActorBuilder::<DeliveryActor>::start_actors_sequentially(&deliveries).await;

    let mut validator = delivery_builder.get_messages().await;

    assert_eq!(
        validator.len(),
        2,
        "Messages sent were 2, since both deliveries inited"
    );

    validator.assert(0, |entry| {
        // First message is Register!?
        entry.type_is::<RegisterDelivery>();

        if let Some(msg) = entry.deserial::<RegisterDelivery>() {
            assert_eq!(msg.address, deliveries[0].name, "address/name is not right");
            assert_eq!(msg.location, (0, 0), "location is not right");
        }
    });

    validator.assert(1, |entry| {
        // Second message is also Register!?
        entry.type_is::<RegisterDelivery>();

        if let Some(msg) = entry.deserial::<RegisterDelivery>() {
            assert_eq!(msg.address, deliveries[1].name, "address/name is not right");
            assert_eq!(msg.location, (1, 1), "location is not right");
        }
    });

    let first_delivery = deliveries[0].addr.clone();

    let state = DeliveryState::new(None);
    first_delivery
        .send(PreviousDeliveryState::new(state.clone()))
        .await;

    validator = delivery_builder.get_messages().await;

    assert_eq!(
        validator.len(),
        1,
        "Messages sent is 1, since only 1 new message was added, the ask for dispatch orders"
    );

    validator.assert(0, |entry| {
        // 2 == last message, is check for active orders?
        entry.type_is::<AskCurrentOrders>();
    });
}

#[actix_rt::test]
async fn test_simple_coordinator_delivery_initialization() {
    let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker_deliveries.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.

    let deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut coordinator_builder).unwrap();

    let coordinators =
        generate_n_coordinator_delivery_actors(1, &mut coordinator_builder, &mut delivery_builder)
            .unwrap();

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        2 * TIMEOUT_MESSAGE_TESTING + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;

    let mut validator = coordinator_builder.get_messages().await;

    let coordinator_validator = MessageValidator::from_iter(
        validator
            .iter()
            .filter(|entry| {
                return !entry.has_target::<AnycastMessage>()
                    && !entry.has_type::<LeaderHearbeat>();
            })
            .cloned(),
    );

    let delivery_validator = MessageValidator::from_iter(
        validator
            .iter()
            .filter(|entry| {
                return entry.has_target::<AnycastMessage>();
            })
            .cloned(),
    );

    //validator.show();

    println!("++COODINATOR VALIDATOR");
    coordinator_validator.show();

    println!("++DELIVERY VALIDATOR");
    delivery_validator.show();

    assert_eq!(
        delivery_validator.len(),
        1,
        "Messages sent were 1 , [Register]"
    );

    assert_eq!(
        coordinator_validator.len(),
        4,
        "Coordinator messages sent were 4, should be [Register, StartElection, NewLeader Notif, NewDelivery]"
    );
}

#[actix_rt::test]
async fn test_simple_delivery_integration_with_coordinator_initialization() {
    let tracker = MessageTracker::new().start();
    let coord_tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(coord_tracker.clone()); // Podria ser otro para separar mensajes.

    let deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut coordinator_builder).unwrap();

    let coordinators =
        generate_n_coordinator_delivery_actors(1, &mut coordinator_builder, &mut delivery_builder)
            .unwrap();

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        2 * TIMEOUT_MESSAGE_TESTING + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;

    let mut validator = coordinator_builder.get_messages().await;

    /*
    let coordinator_validator = MessageValidator::from_iter(
        validator.iter().filter(|entry| {
                return !entry.has_target::<AnycastMessage>()
                    && !entry.has_type::<LeaderHearbeat>()
                ;
            }).cloned()
        );
    */

    let delivery_validator = MessageValidator::from_iter(
        validator
            .iter()
            .filter(|entry| {
                return entry.has_target::<AnycastMessage>();
            })
            .cloned(),
    );

    delivery_validator.show();
    assert_eq!(
        delivery_validator.len(),
        2,
        "Delivery Messages sent were 1 [register, PreviousState, AskCurrentOrders]"
    );
}
