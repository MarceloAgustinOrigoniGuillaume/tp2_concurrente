//use pedidos_rust::json_compare;
use actix::prelude::*;

//use pedidos_rust::deserial::event::Event;
//use pedidos_rust::wrappers::cluster_sender;
//use pedidos_rust::wrappers::distributed_cluster_sender::DistributedClusterSender;
//use pedidos_rust::configs::DistributedNodeSpec;
//use pedidos_rust::deserial::resolver::*;
//use pedidos_rust::testing::actor_messages::*;

use pedidos_rust::testing::actor_builder::*;
use pedidos_rust::testing::actor_messages::EventValidator;

use pedidos_rust::testing::message_tracker::MessageTracker;

use pedidos_rust::testing::shortcuts::comensal::get_simple_comensal_builder;
use pedidos_rust::testing::shortcuts::repartidor::*;

use pedidos_rust::repartidor::coordinator::{
    DeliveryCoordinator, TIMEOUT_ELECTION, TIMEOUT_HEARTBEAT, TIMEOUT_REGISTER,
};
use pedidos_rust::repartidor::delivery::DeliveryActor;

use pedidos_rust::common::distributed_messages::*;
use pedidos_rust::redirect::messages::*;
use pedidos_rust::repartidor::messages::*;
use pedidos_rust::repartidor::sync_messages::*;

use pedidos_rust::actors::comensal::Notificar;
use pedidos_rust::common::estado_del_pedido::EstadoDelPedido::*;

fn is_election_message(entry: &EventValidator, name: &String, weight: usize) -> bool {
    if entry.has_type::<ElectionMessage>() {
        entry.type_is::<ElectionMessage>();
        if let Some(msg) = entry.deserial::<ElectionMessage>() {
            assert_eq!(msg.address, *name, "address/name is not right");
            assert_eq!(msg.number, weight, "weight is not right");
        }

        return true;
    }
    return false;
}

fn verify_ack_messages(
    first_ack: &EventValidator,
    second_ack: &EventValidator,
    target_first: usize,
    target_second: usize,
) {
    first_ack.type_is::<AckMessage>();
    second_ack.type_is::<AckMessage>();

    let target_first_node = UnicastMessage::name_type(target_first);
    let target_second_node = UnicastMessage::name_type(target_second);

    // Take into account order may be different.
    assert!(
        (first_ack.has_target_str(&target_first_node)
            && second_ack.has_target_str(&target_second_node))
            || (first_ack.has_target_str(&target_second_node)
                && second_ack.has_target_str(&target_first_node)),
        "First ack and Second ack did not give an ack to both first node and second node."
    );
}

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
    let _ = first_delivery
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
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut coordinator_builder).unwrap();

    let coordinators = generate_n_coordinator_delivery_actors(
        1,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;

    let validator = coordinator_builder.get_messages().await;
    /*
        return entry.has_source_str(&coordinators[0].name)
            && !entry.has_type::<LeaderHearbeat>();
    */

    let target_for_delivery = EventValidator::name_target(&deliveries[0].name);

    let coordinator_responses_validator = validator.with_filter_target(&target_for_delivery);

    let delivery_validator = validator.with_filter_src(&deliveries[0].name);

    //validator.show();

    println!("++COODINATOR RESPONSES VALIDATOR");
    coordinator_responses_validator.show();

    println!("++DELIVERY VALIDATOR");
    delivery_validator.show();

    assert_eq!(
        delivery_validator.len(),
        2,
        "Messages sent were 2 , [Register, AskCurrentOrders]"
    );

    //[Register, StartElection, NewLeader Notif]
    assert_eq!(
        coordinator_responses_validator.len(),
        2,
        "Coordinator response messages sent were 2, should be [PreviousState, ListOrders]"
    );

    // Assert content
    delivery_validator.assert(0, |entry| {
        // First message from delivery
        entry.type_is::<RegisterDelivery>();
        if let Some(msg) = entry.deserial::<RegisterDelivery>() {
            assert_eq!(msg.address, deliveries[0].name, "address/name is not right");
            assert_eq!(msg.location, (0, 0), "location is not right");
        }
    });

    let previous_state_message = coordinator_responses_validator.get_ref(0);
    previous_state_message.type_is::<PreviousDeliveryState>();
    if let Some(msg) = previous_state_message.deserial::<PreviousDeliveryState>() {
        assert_eq!(
            msg.state.active_order.is_none(),
            true,
            "Previous state order should be None"
        );
    }

    let ask_current_orders = delivery_validator.get_ref(1);

    // Second message from delivery, since no previous state. Is the ask of
    ask_current_orders.type_is::<AskCurrentOrders>();

    assert!(
        previous_state_message.before(ask_current_orders),
        "PreviousStateMessage should have happened before AskCurrentOrders"
    );
    if let Some(msg) = ask_current_orders.deserial::<AskCurrentOrders>() {
        assert_eq!(msg.address, deliveries[0].name, "address/name is not right");
        assert_eq!(msg.location, (0, 0), "location is not right");
    }

    coordinator_responses_validator.assert(1, |entry| {
        // Second message to delivery is the response to AskCurrentOrders. ListActiveOrders, empty since none were registered.
        entry.type_is::<ListActiveOrders>();
        assert!(
            ask_current_orders.before(entry),
            "AskCurrentOrders from delivery should have happened before ListActiveOrders"
        );
        if let Some(msg) = entry.deserial::<ListActiveOrders>() {
            assert_eq!(
                msg.orders.len(),
                0,
                "Active/Dispatch orders should be empty"
            );
        }
    });
}

#[actix_rt::test]
async fn test_simple_coordinator_delivery_can_take_order_notify() {
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut coordinator_builder).unwrap();

    let coordinators = generate_n_coordinator_delivery_actors(
        1,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;
    let _ = coordinator_builder.get_messages().await; // Ignore first batch of messages. Pop them basically.

    let order = Order::new(
        &"Comensal-1".to_string(),
        (0, 0), // Comensal location
        (3, 3), // Restaurant location
    );
    let _ = coordinators[0]
        .addr
        .send(DispatchOrder::new(order.clone()))
        .await;

    // Wait for some time to give time for delivery to send take order
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    //NotifyPendingOrder

    let validator = coordinator_builder.get_messages().await;

    let target_for_delivery = EventValidator::name_target(&deliveries[0].name);

    let coordinator_responses_validator = validator.with_filter_target(&target_for_delivery);

    let delivery_validator = validator.with_filter_src(&deliveries[0].name);

    println!("++COODINATOR RESPONSES VALIDATOR");
    coordinator_responses_validator.show();

    println!("++DELIVERY VALIDATOR");
    delivery_validator.show();

    assert_eq!(
        delivery_validator.len(),
        1,
        "Delivery Messages sent were 1 , [TakeOrder]"
    );

    assert_eq!(
        coordinator_responses_validator.len(),
        2,
        "Coordinator response messages sent were 2, should be [NotifyNewPending, TakeActionSuccess]"
    );

    delivery_validator.assert(0, |entry| {
        // First message from delivery
        entry.type_is::<TakeOrder>();
        if let Some(msg) = entry.deserial::<TakeOrder>() {
            assert_eq!(
                msg.delivery_adr, deliveries[0].name,
                "address/name is not right"
            );

            // Is it needed on take order to send everything? Who knows... but for now it does!
            assert_eq!(
                msg.order.client_adr, order.client_adr,
                "Order client addr not right"
            );
            assert_eq!(
                msg.order.client_location, order.client_location,
                "Order client location not the same"
            );
            assert_eq!(
                msg.order.restaurant_location, order.restaurant_location,
                "Order Restaurant location not the same"
            );
        }
    });

    coordinator_responses_validator.assert(1, |entry| {
        // First message from delivery
        entry.type_is::<TakeActionSuccess>();
        if let Some(msg) = entry.deserial::<TakeActionSuccess>() {
            assert_eq!(
                msg.order.client_adr, order.client_adr,
                "Order client addr not right"
            );
            assert_eq!(
                msg.order.client_location, order.client_location,
                "Order client location not the same"
            );
            assert_eq!(
                msg.order.restaurant_location, order.restaurant_location,
                "Order Restaurant location not the same"
            );
        }
    });
}

#[actix_rt::test]
async fn test_simple_coordinator_delivery_reinitialization_after_delivery_shutdown() {
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut coordinator_builder).unwrap();

    let coordinators = generate_n_coordinator_delivery_actors(
        1,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;

    let order = Order::new(
        &"Comensal-1".to_string(),
        (0, 0), // Comensal location
        (3, 3), // Restaurant location
    );
    let _ = coordinators[0]
        .addr
        .send(DispatchOrder::new(order.clone()))
        .await;

    // Wait for some time to give time for delivery to send take order , may or not be needed.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let _ = coordinator_builder.get_messages().await;

    ActorBuilder::<DeliveryActor>::stop_actor(&mut deliveries[0], 100).await;

    // Re create actor
    recreate_delivery(
        0,
        &mut deliveries[0],
        &mut delivery_builder,
        &mut coordinator_builder,
    )
    .unwrap();

    // And after re start it.
    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;

    // Wait for some time to give time for delivery to send take order , may or not be needed.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let validator = coordinator_builder.get_messages().await;

    let target_for_delivery = EventValidator::name_target(&deliveries[0].name);

    let coordinator_responses_validator = validator.with_filter_target(&target_for_delivery);

    let delivery_validator = validator.with_filter_src(&deliveries[0].name);

    coordinator_responses_validator.show();
    delivery_validator.show();
    assert_eq!(
        delivery_validator.len(),
        1,
        "Delivery Messages sent were 1 , [Register], since had previous"
    );

    //[Register, StartElection, NewLeader Notif]
    assert_eq!(
        coordinator_responses_validator.len(),
        1,
        "Coordinator response messages sent were 1, should be [PreviousState]"
    );

    delivery_validator.assert(0, |entry| {
        // First message from delivery
        entry.type_is::<RegisterDelivery>();
        if let Some(msg) = entry.deserial::<RegisterDelivery>() {
            assert_eq!(msg.address, deliveries[0].name, "address/name is not right");
            assert_eq!(msg.location, (0, 0), "location is not right");
        }
    });

    let previous_state_message = coordinator_responses_validator.get_ref(0);
    previous_state_message.type_is::<PreviousDeliveryState>();
    if let Some(msg) = previous_state_message.deserial::<PreviousDeliveryState>() {
        assert_eq!(
            msg.state.active_order.is_some(),
            true,
            "Previous state order should be something"
        );

        match msg.state.active_order {
            Some(prev_order) => {
                assert_eq!(
                    prev_order.client_adr, order.client_adr,
                    "Prev Order client addr not right"
                );
                assert_eq!(
                    prev_order.client_location, order.client_location,
                    "Prev Order client location not the same"
                );
                assert_eq!(
                    prev_order.restaurant_location, order.restaurant_location,
                    "Prev Order Restaurant location not the same"
                );
            }
            _ => {}
        }
    }
}

#[actix_rt::test]
async fn test_simple_delivery_integration_with_coordinator_initialization() {
    let tracker = MessageTracker::new().start();
    let coord_tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(coord_tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let deliveries =
        generate_n_delivery_actors(1, &mut delivery_builder, &mut coordinator_builder).unwrap();

    let coordinators = generate_n_coordinator_delivery_actors(
        1,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]).await;

    let validator = coordinator_builder.get_messages().await;

    /*
    let coordinator_validator = MessageValidator::from_iter(
        validator.iter().filter(|entry| {
                return !entry.has_target::<AnycastMessage>()
                    && !entry.has_type::<LeaderHearbeat>()
                ;
            }).cloned()
        );
    */

    let delivery_validator = validator.with_filter_by(|entry| {
        return entry.has_target::<AnycastMessage>();
    });

    delivery_validator.show();
    assert_eq!(
        delivery_validator.len(),
        2,
        "Delivery Messages sent were 1 [register, PreviousState, AskCurrentOrders]"
    );
}

#[actix_rt::test]
async fn test_simple_leader_election() {
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut coordinators = generate_n_coordinator_delivery_actors(
        3,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[0]);

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[2]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    ActorBuilder::<DeliveryCoordinator>::do_stop_actor(&mut coordinators[0]);
    ActorBuilder::<DeliveryCoordinator>::do_stop_actor(&mut coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::stop_actor(&mut coordinators[2], 100).await;

    let validator = coordinator_builder.get_messages().await;

    //[Register, StartElection, NewLeader Notif]

    //let target_for_delivery = EventValidator::name_target(&deliveries[0].name);

    //let coordinator_responses_validator = validator.with_filter_target(&target_for_delivery);

    let first_coord_msgs = validator.with_filter_src(&coordinators[0].name);
    let second_coord_msgs = validator.with_filter_src(&coordinators[1].name);
    let third_coord_msgs = validator.with_filter_src(&coordinators[2].name);

    println!("------------- FIRST COORD");
    first_coord_msgs.show();

    println!("------------- SECOND COORD");
    second_coord_msgs.show();

    println!("------------- THIRD COORD");
    third_coord_msgs.show();

    // Verify only 1 NewLeaderMessage

    let count_new_leaders = validator
        .iter()
        .filter(|entry| entry.has_type::<NewLeaderMessage>())
        .count();
    assert_eq!(count_new_leaders, 1, "Only 1 NewLeaderMessage was sent.");

    assert_eq!(
        first_coord_msgs.len(),
        2,
        "First Coordinator lesser weight should have sent 2 messages, [RegisterNode, StartElection]"
    );

    assert_eq!(
        second_coord_msgs.len(),
        3,
        "Second Coordinator should have sent 3 messages, [RegisterNode, StartElection, Ack]"
    );

    assert_eq!(
        third_coord_msgs.len(),
        6,
        "First Coordinator lesser weight should have sent 6 messages, [RegisterNode, StartElection, 2 ACKS, NewLeader , Hearbeat]"
    );

    // Only verify third coord?
    third_coord_msgs.assert(0, |entry| {
        // First message from delivery
        entry.type_is::<RegisterDistributedNode>();
        if let Some(msg) = entry.deserial::<RegisterDistributedNode>() {
            assert_eq!(
                msg.address, coordinators[2].name,
                "address/name is not right"
            );
        }
    });

    let mut messages = Vec::new();

    messages.push(third_coord_msgs.get_ref(1));
    messages.push(third_coord_msgs.get_ref(2));
    messages.push(third_coord_msgs.get_ref(3));

    let acks = messages
        .iter()
        .filter(|itm| !is_election_message(itm, &coordinators[2].name, 2))
        .collect::<Vec<_>>();

    assert!(
        acks.len() == 2,
        "There should be an election message on the third coordinator first three messages"
    );

    verify_ack_messages(acks[0], acks[1], 0, 1);

    third_coord_msgs.assert(4, |entry| {
        entry.type_is::<NewLeaderMessage>();
        if let Some(msg) = entry.deserial::<NewLeaderMessage>() {
            assert_eq!(
                msg.address, coordinators[2].name,
                "address/name is not right"
            );
        }
    });

    third_coord_msgs.assert(5, |entry| {
        entry.type_is::<LeaderHearbeat>();
        if let Some(msg) = entry.deserial::<LeaderHearbeat>() {
            assert_eq!(
                msg.address, coordinators[2].name,
                "address/name is not right"
            );
        }
    });
}

#[actix_rt::test]
async fn test_simple_leader_re_election_after_leader_died() {
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut coordinators = generate_n_coordinator_delivery_actors(
        3,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[0]);

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[2]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    let _ = coordinator_builder.get_messages().await; // Already tested.

    // Kill the actual leader.
    ActorBuilder::<DeliveryCoordinator>::stop_actor(&mut coordinators[2], 100).await;

    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_HEARTBEAT * (3) + TIMEOUT_ELECTION,
    ))
    .await;

    let validator = coordinator_builder.get_messages().await;

    let first_coord_msgs = validator.with_filter_src(&coordinators[0].name);
    let second_coord_msgs = validator.with_filter_src(&coordinators[1].name);
    let mut third_coord_msgs = validator.with_filter_src(&coordinators[2].name);

    third_coord_msgs = third_coord_msgs.with_filter_by(|entry| !entry.has_type::<LeaderHearbeat>());

    println!("------------- FIRST COORD");
    first_coord_msgs.show();

    println!("------------- SECOND COORD");
    second_coord_msgs.show();

    println!("------------- THIRD COORD");
    third_coord_msgs.show();

    assert_eq!(
        third_coord_msgs.len(),
        0,
        "Prev Leader should not have sent anything"
    );

    // Verify only 1 NewLeaderMessage

    let count_new_leaders = validator
        .iter()
        .filter(|entry| entry.has_type::<NewLeaderMessage>())
        .count();
    assert_eq!(count_new_leaders, 1, "Only 1 NewLeaderMessage was sent.");

    assert_eq!(
        first_coord_msgs.len(),
        1,
        "First Coordinator lesser weight should have sent 1 message, [StartElection]"
    );

    assert_eq!(
        second_coord_msgs.len(),
        4,
        "Second Coordinator should have sent 4 messages, [StartElection, Ack, NewLeaderMessage, Heartbeat]"
    );

    // Only verify third coord?
    let election_message = second_coord_msgs.get_ref(0);
    let first_ack = second_coord_msgs.get_ref(1);

    if election_message.has_type::<ElectionMessage>() {
        // First message from coord was election
        election_message.type_is::<ElectionMessage>();
        if let Some(msg) = election_message.deserial::<ElectionMessage>() {
            assert_eq!(
                msg.address, coordinators[1].name,
                "address/name is not right"
            );
            assert_eq!(msg.number, 1, "weight is not right");
        }
        first_ack.type_is::<AckMessage>();
        let target_first_node = UnicastMessage::name_type(0);

        // Take into account order may be different.
        assert!(
            first_ack.has_target_str(&target_first_node),
            "First ack and Second ack did not give an ack to both first node and second node."
        );
    } else {
        // First message from coord was election
        first_ack.type_is::<ElectionMessage>();
        if let Some(msg) = first_ack.deserial::<ElectionMessage>() {
            assert_eq!(
                msg.address, coordinators[1].name,
                "address/name is not right"
            );
            assert_eq!(msg.number, 1, "weight is not right");
        }
        election_message.type_is::<AckMessage>();
        let target_first_node = UnicastMessage::name_type(0);

        // Take into account order may be different.
        assert!(
            election_message.has_target_str(&target_first_node),
            "First ack and Second ack did not give an ack to both first node and second node."
        );
    }

    second_coord_msgs.assert(2, |entry| {
        entry.type_is::<NewLeaderMessage>();
        if let Some(msg) = entry.deserial::<NewLeaderMessage>() {
            assert_eq!(
                msg.address, coordinators[1].name,
                "address/name is not right"
            );
        }
    });

    second_coord_msgs.assert(3, |entry| {
        entry.type_is::<LeaderHearbeat>();
        if let Some(msg) = entry.deserial::<LeaderHearbeat>() {
            assert_eq!(
                msg.address, coordinators[1].name,
                "address/name is not right"
            );
        }
    });
}

#[actix_rt::test]
async fn test_simple_forwards_new_delivery_and_new_order() {
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut coordinators = generate_n_coordinator_delivery_actors(
        3,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[0]);

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[2]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    let _ = coordinator_builder.get_messages().await; // Ignore messages

    // As of now coordinators[2] should be the leader. Send to coourdinators[1] and coordinators[0] new deliveries.
    let delivery1 = "Delivery-1".to_string();
    let delivery2 = "Delivery-2".to_string();
    let comensal1 = "Comensal-1".to_string();

    let target_delivery1 = EventValidator::name_target(&delivery1);
    let target_delivery2 = EventValidator::name_target(&delivery2);
    let _target_comensal1 = EventValidator::name_target(&comensal1);

    coordinators[0]
        .addr
        .do_send(RegisterDelivery::new(&delivery1, (0, 0)));
    coordinators[2].addr.do_send(DispatchOrder::new(Order {
        client_adr: comensal1.clone(),
        client_location: (5, 5),
        restaurant_location: (1, 1),
    }));
    let _ = coordinators[1]
        .addr
        .send(RegisterDelivery::new(&delivery2, (0, 0)))
        .await;

    ActorBuilder::<DeliveryCoordinator>::do_stop_actor(&mut coordinators[0]);
    ActorBuilder::<DeliveryCoordinator>::do_stop_actor(&mut coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::stop_actor(&mut coordinators[2], 100).await;

    let mut validator = coordinator_builder.get_messages().await;

    validator = validator.with_filter_by(|entry| !entry.has_type::<LeaderHearbeat>());

    let first_coord_msgs = validator.with_filter_src(&coordinators[0].name);
    let second_coord_msgs = validator.with_filter_src(&coordinators[1].name);
    let third_coord_msgs = validator.with_filter_src(&coordinators[2].name);

    println!("------------- FIRST COORD");
    first_coord_msgs.show();

    println!("------------- SECOND COORD");
    second_coord_msgs.show();

    println!("------------- THIRD COORD");
    third_coord_msgs.show();

    assert_eq!(
        first_coord_msgs.len(),
        2,
        "First Coordinator lesser weight should have sent 2 messages, [ForwardNewDelivery, PreviousState]"
    );

    assert_eq!(
        second_coord_msgs.len(),
        2,
        "Second Coordinator should have sent 2 messages, [ForwardNewDelivery, PreviousState]"
    );

    assert_eq!(
        third_coord_msgs.len(),
        1,
        "New messages from leader are from dispatch order, [ForwardNewOrder]"
    );

    first_coord_msgs.assert(0, |entry| {
        entry.type_is::<ForwardNewDelivery>();

        if let Some(msg) = entry.deserial::<ForwardNewDelivery>() {
            assert_eq!(msg.delivery_addr, delivery1, "address/name is not right");
        }
    });

    first_coord_msgs.assert(1, |entry| {
        entry.type_is::<PreviousDeliveryState>();
        entry.has_target_str(&target_delivery1);

        if let Some(msg) = entry.deserial::<PreviousDeliveryState>() {
            assert_eq!(
                msg.state.active_order.is_none(),
                true,
                "Previous state order should be None"
            );
        }
    });

    second_coord_msgs.assert(0, |entry| {
        entry.type_is::<ForwardNewDelivery>();

        if let Some(msg) = entry.deserial::<ForwardNewDelivery>() {
            assert_eq!(msg.delivery_addr, delivery2, "address/name is not right");
        }
    });

    second_coord_msgs.assert(1, |entry| {
        entry.type_is::<PreviousDeliveryState>();
        entry.has_target_str(&target_delivery2);

        if let Some(msg) = entry.deserial::<PreviousDeliveryState>() {
            assert_eq!(
                msg.state.active_order.is_none(),
                true,
                "Previous state order should be None"
            );
        }
    });

    third_coord_msgs.assert(0, |entry| {
        entry.type_is::<ForwardNewOrder>();

        if let Some(msg) = entry.deserial::<ForwardNewOrder>() {
            assert_eq!(msg.order.client_adr, comensal1, "address/name is not right");
            assert_eq!(
                msg.order.client_location,
                (5, 5),
                "client location is not right"
            );
            assert_eq!(
                msg.order.restaurant_location,
                (1, 1),
                "restaurant location is not right"
            );
        }
    });
}

#[actix_rt::test]
async fn test_simple_double_take_order_protocol_to_leader() {
    //let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let mut comensal_builder = get_simple_comensal_builder(tracker.clone());

    let mut coordinators = generate_n_coordinator_delivery_actors(
        3,
        &mut coordinator_builder,
        &mut delivery_builder,
        &mut comensal_builder,
    )
    .unwrap();

    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::do_start_actor(&coordinators[0]);

    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[2]).await;
    tokio::time::sleep(std::time::Duration::from_millis(
        TIMEOUT_REGISTER + TIMEOUT_ELECTION,
    ))
    .await; // Wait for timeouts on register and set leader

    // As of now coordinators[2] should be the leader. Send to coourdinators[1] and coordinators[0] new deliveries.
    let delivery1 = "Delivery-1".to_string();
    let delivery2 = "Delivery-2".to_string();
    let comensal1 = "Comensal-1".to_string();

    let target_delivery1 = EventValidator::name_target(&delivery1);
    let target_delivery2 = EventValidator::name_target(&delivery2);
    let target_comensal1 = EventValidator::name_target(&comensal1);
    let target_leader = UnicastMessage::name_type(2);

    let order = Order {
        client_adr: comensal1.clone(),
        client_location: (5, 5),
        restaurant_location: (1, 1),
    };

    coordinators[0]
        .addr
        .do_send(RegisterDelivery::new(&delivery1, (0, 0)));
    coordinators[2]
        .addr
        .do_send(DispatchOrder::new(order.clone()));
    let _ = coordinators[1]
        .addr
        .send(RegisterDelivery::new(&delivery2, (0, 0)))
        .await;

    tokio::time::sleep(std::time::Duration::from_millis(20)).await; // Just in case to let things process

    let _ = coordinator_builder.get_messages().await; // Ignore Messages since already tested

    // Two coordinators would receive at about the same time the take order
    coordinators[0]
        .addr
        .do_send(TakeOrder::new(delivery1.clone(), order.clone()));
    let _ = coordinators[1]
        .addr
        .send(TakeOrder::new(delivery2.clone(), order.clone()))
        .await;

    ActorBuilder::<DeliveryCoordinator>::do_stop_actor(&mut coordinators[0]);
    ActorBuilder::<DeliveryCoordinator>::do_stop_actor(&mut coordinators[1]);
    ActorBuilder::<DeliveryCoordinator>::stop_actor(&mut coordinators[2], 100).await;

    let validator = coordinator_builder.get_messages().await;

    let first_coord_msgs = validator.with_filter_src(&coordinators[0].name);
    let second_coord_msgs = validator.with_filter_src(&coordinators[1].name);
    let third_coord_msgs = validator.with_filter_src(&coordinators[2].name);

    println!("------------- FIRST COORD");
    first_coord_msgs.show();

    println!("------------- SECOND COORD");
    second_coord_msgs.show();

    println!("------------- THIRD COORD");
    third_coord_msgs.show();

    assert_eq!(
        first_coord_msgs.len(),
        1,
        "First Coordinator lesser weight should have sent 1 message, [ForwardTakeOrder]"
    );

    assert_eq!(
        second_coord_msgs.len(),
        1,
        "Second Coordinator should have sent 2 messages, [ForwardTakeOrder]"
    );

    first_coord_msgs.assert(0, |entry| {
        entry.type_is::<ForwardTakeOrder>();
        entry.has_target_str(&target_leader);

        if let Some(msg) = entry.deserial::<ForwardTakeOrder>() {
            assert_eq!(
                msg.delivery_addr, delivery1,
                "Delivery address is not right"
            );

            assert_eq!(
                msg.order.client_adr, order.client_adr,
                "address/name is not right"
            );
            assert_eq!(
                msg.order.client_location, order.client_location,
                "client location is not right"
            );
            assert_eq!(
                msg.order.restaurant_location, order.restaurant_location,
                "restaurant location is not right"
            );
        }
    });

    second_coord_msgs.assert(0, |entry| {
        entry.type_is::<ForwardTakeOrder>();
        entry.has_target_str(&target_leader);

        if let Some(msg) = entry.deserial::<ForwardTakeOrder>() {
            assert_eq!(
                msg.delivery_addr, delivery2,
                "Delivery address is not right"
            );

            assert_eq!(
                msg.order.client_adr, order.client_adr,
                "address/name is not right"
            );
            assert_eq!(
                msg.order.client_location, order.client_location,
                "client location is not right"
            );
            assert_eq!(
                msg.order.restaurant_location, order.restaurant_location,
                "restaurant location is not right"
            );
        }
    });

    assert_eq!(
        third_coord_msgs.len(),
        4,
        "New messages from leader are [TakeActionSuccess, Notificar to client, NotifyTakenOrder, TakeActionFailed]"
    );

    third_coord_msgs.assert(0, |entry| {
        entry.type_is::<TakeActionSuccess>();
        entry.has_target_str(&target_delivery1);

        if let Some(msg) = entry.deserial::<TakeActionSuccess>() {
            assert_eq!(
                msg.order.client_adr, order.client_adr,
                "address/name is not right"
            );
            assert_eq!(
                msg.order.client_location, order.client_location,
                "client location is not right"
            );
            assert_eq!(
                msg.order.restaurant_location, order.restaurant_location,
                "restaurant location is not right"
            );
        }
    });

    third_coord_msgs.assert(1, |entry| {
        entry.type_is::<Notificar>();
        entry.has_target_str(&target_comensal1);

        if let Some(msg) = entry.deserial::<Notificar>() {
            assert_eq!(
                format!("{}", msg.nuevo_estado_del_pedido),
                format!("{}", EnCamino),
                "New State of order is not right! should be EnCamino"
            );
        }
    });

    third_coord_msgs.assert(2, |entry| {
        entry.type_is::<NotifyTakenOrder>();
        entry.has_target::<BroadCastMessage>();

        if let Some(msg) = entry.deserial::<NotifyTakenOrder>() {
            assert_eq!(
                msg.order.client_adr, order.client_adr,
                "address/name is not right"
            );
            assert_eq!(
                msg.order.client_location, order.client_location,
                "client location is not right"
            );
            assert_eq!(
                msg.order.restaurant_location, order.restaurant_location,
                "restaurant location is not right"
            );
        }
    });

    third_coord_msgs.assert(3, |entry| {
        entry.type_is::<TakeActionFailed>();
        entry.has_target_str(&target_delivery2);
    });
}
