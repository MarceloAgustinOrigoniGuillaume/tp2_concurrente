//use pedidos_rust::json_compare;
use actix::prelude::*;
//use pedidos_rust::deserial::event::Event;



use pedidos_rust::wrappers::cluster_sender;
use pedidos_rust::testing::distributed_cluster_sender::DistributedClusterSender;

use pedidos_rust::configs::DistributedNodeSpec;
use pedidos_rust::deserial::resolver::*;


use pedidos_rust::testing::message_tracker::MessageTracker;
use pedidos_rust::testing::actor_messages::*;
use pedidos_rust::testing::actor_builder::*;
use pedidos_rust::testing::shortcuts::repartidor::*;
//use pedidos_rust::testing::message_validator::MessageValidator;


use pedidos_rust::repartidor::delivery::DeliveryActor;
use pedidos_rust::repartidor::messages::*;
use pedidos_rust::repartidor::coordinator::DeliveryCoordinator;
use pedidos_rust::common::distributed_manager::DistributedManager;


use std::sync::{Arc, Mutex};


#[actix_rt::test]
async fn test_builder_creation_single_actor_type() {

    let tracker = MessageTracker::new().start();

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<TakeActionFailed>();
    
    let mut builder: ActorBuilder<DeliveryActor> = ActorBuilder::new(tracker.clone(), resolver);//

    let names= vec!["DeliveryActor-1", "DeliveryActor-2"];

    let actors = builder.create_actors(|index, name, redirector| {
        let sender = cluster_sender::ClusterSender::new_mock(redirector);//cluster_sender::ClusterSender::new_mock(redirector);

        let pos: i32 = index.try_into().unwrap();

        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, &names).unwrap();

    assert_eq!(
        actors.len(), 2,
        "Actors created were 2"
    );

    let validator = builder.get_messages().await;

    assert_eq!(
        validator.len(), 0,
        "Messages sent were 0"
    );

}


#[actix_rt::test]
async fn test_builder_creation_with_closure_extensible_to_many_types() {
    let tracker = MessageTracker::new().start();

    let mut resolver = ResolverBuilder::new();
    resolver.add_message::<TakeActionFailed>();

    let mut builder: ActorBuilder<DeliveryActor> = ActorBuilder::new(tracker.clone(), resolver);//

    let names= vec!["DeliveryActor-1", "DeliveryActor-2"];


    let second_redirector:RedirectorType<DeliveryActor> = builder.clone_redirector();

    let actors = builder.gen_actors(|index, name| {
        let sender = cluster_sender::ClusterSender::new_mock(second_redirector.clone());//cluster_sender::ClusterSender::new_mock(redirector);

        let pos: i32 = index.try_into().unwrap();

        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, &names).unwrap();

    assert_eq!(
        actors.len(), 2,
        "Actors created were 2"
    );

    let validator = builder.get_messages().await;

    assert_eq!(
        validator.len(), 0,
        "Messages sent were 0"
    );

}


#[actix_rt::test]
async fn test_simple_delivery_initialization_tracks_messages() {

    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let deliveries= vec!["DeliveryActor-1", "DeliveryActor-2"];
    let delivery_redirector = delivery_builder.clone_redirector();

    let delivery_actors = delivery_builder.gen_actors(|index, name| {
        let sender = cluster_sender::ClusterSender::new_mock(delivery_redirector.clone());
        let pos: i32 = index.try_into().unwrap();
        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, &deliveries).unwrap();

    ActorBuilder::<DeliveryActor>::start_actors(&delivery_actors);

    // No es ideal.. se deberia hacer algun wait por alguna variable? con timeout
    tokio::time::sleep(std::time::Duration::from_millis(100)).await; 

    let validator = delivery_builder.get_messages().await;
    
    assert_eq!(
        validator.len(), 2,
        "Messages sent were 2, since both deliveries inited"
    );

    //delivery_actors[0].addr.send(PreviousState{}).await;
    
}

#[actix_rt::test]
async fn test_simple_mock_send_message_to_actor() {

    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());
    let deliveries= vec!["DeliveryActor-1", "DeliveryActor-2"];
    let delivery_redirector = delivery_builder.clone_redirector();

    let delivery_actors = delivery_builder.gen_actors(|index, name| {
        let sender = cluster_sender::ClusterSender::new_mock(delivery_redirector.clone());
        let pos: i32 = index.try_into().unwrap();
        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, &deliveries).unwrap();

    ActorBuilder::<DeliveryActor>::start_actor(&delivery_actors[0]);
    ActorBuilder::<DeliveryActor>::start_actor(&delivery_actors[1]);

    // No es ideal.. se deberia hacer algun wait por alguna variable? con timeout
    tokio::time::sleep(std::time::Duration::from_millis(100)).await; 

    let mut validator = delivery_builder.get_messages().await;
    
    assert_eq!(
        validator.len(), 2,
        "Messages sent were 2, since both deliveries inited"
    );

    validator.assert(0, |entry|{ // First message is Register!?
        entry.type_is::<RegisterDelivery>();
        
        if let Some(msg) = entry.deserial::<RegisterDelivery>() {
            assert_eq!(msg.address, deliveries[0], "address/name is not right");
            assert_eq!(msg.location, (0,0), "location is not right");
        }
    });

    validator.assert(1, |entry|{ // Second message is also Register!?
        entry.type_is::<RegisterDelivery>();
        
        if let Some(msg) = entry.deserial::<RegisterDelivery>() {
            assert_eq!(msg.address, deliveries[1], "address/name is not right");
            assert_eq!(msg.location, (1,1), "location is not right");
        }
    });


    let first_delivery = delivery_actors[0].addr.clone();

    let state = DeliveryState::new(None);
    first_delivery.send(PreviousDeliveryState::new(state.clone())).await;

    validator = delivery_builder.get_messages().await;
    
    assert_eq!(
        validator.len(), 1,
        "Messages sent is 1, since only 1 new message was added, the ask for dispatch orders"
    );

    validator.assert(0, |entry|{ // 2 == last message, is check for active orders?
        entry.type_is::<AskCurrentOrders>();
    });
}




#[actix_rt::test]
async fn test_simple_coordinator_delivery_initialization() {

    let tracker_deliveries = MessageTracker::new().start();
    let tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker_deliveries.clone());    
    let delivery_names= vec!["DeliveryActor-1"];
    let delivery_redirector = delivery_builder.clone_redirector();

    let mut coordinator_builder = get_simple_coordinator_builder(tracker.clone()); // Podria ser otro para separar mensajes.
    let coordinator_names= vec!["CoordinatorDelivery-1"];
    let coordinator_redirector = coordinator_builder.clone_redirector();


    let deliveries = delivery_builder.gen_actors(|index, name| {
        let sender = cluster_sender::ClusterSender::new_mock(delivery_redirector.clone());
        let pos: i32 = index.try_into().unwrap();
        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, &delivery_names).unwrap();

    let coordinators = coordinator_builder.gen_actors(|index, name| {

        // internal redirector for leader first, then a target for answering. 
        let sender = DistributedClusterSender::new_mock(coordinator_redirector.clone(), delivery_redirector.clone());
        let pos: i32 = index.try_into().unwrap();

        DeliveryCoordinator::new(
            DistributedManager::new(
                &DistributedNodeSpec {
                    ip: name.clone(),
                    weight: index
                }
                , 
                index,
                sender
            )
        ).start()
    }, &coordinator_names).unwrap();

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]);
    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]);

    // No es ideal.. se deberia hacer algun wait por alguna variable? con timeout
    // Sleep de 1500 para tomar en cuenta el sleep inicial del coordinator
    tokio::time::sleep(std::time::Duration::from_millis(2000)).await; 

    let mut validator = coordinator_builder.get_messages().await;
    
    validator.show();
    assert_eq!(
        validator.len(), 2,
        "Messages sent were 1, only Coordinator message should be tracked by this builder"
    );
}


#[actix_rt::test]
async fn test_simple_delivery_integration_with_coordinator_initialization() {

    let tracker = MessageTracker::new().start();
    let coord_tracker = MessageTracker::new().start();

    let mut delivery_builder = get_simple_delivery_builder(tracker.clone());    
    let delivery_names= vec!["DeliveryActor-1"];
    let delivery_redirector = delivery_builder.clone_redirector();

    let mut coordinator_builder = get_simple_coordinator_builder(coord_tracker.clone()); // Podria ser otro para separar mensajes.
    let coordinator_names= vec!["CoordinatorDelivery-1"];
    let coordinator_redirector = coordinator_builder.clone_redirector();


    let deliveries = delivery_builder.gen_actors(|index, name| {
        let sender = cluster_sender::ClusterSender::new_mock(delivery_redirector.clone());
        let pos: i32 = index.try_into().unwrap();
        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, &delivery_names).unwrap();


    let coordinators = coordinator_builder.gen_actors(|index, name| {

        // internal redirector for leader first, then a target for answering. 
        let sender = DistributedClusterSender::new_mock(coordinator_redirector.clone(), delivery_redirector.clone());
        let pos: i32 = index.try_into().unwrap();

        DeliveryCoordinator::new(
            DistributedManager::new(
                &DistributedNodeSpec {
                    ip: name.clone(),
                    weight: index
                }
                , 
                index,
                sender
            )
        ).start()
    }, &coordinator_names).unwrap();

    ActorBuilder::<DeliveryActor>::start_actor(&deliveries[0]);
    ActorBuilder::<DeliveryCoordinator>::start_actor(&coordinators[0]);

    // No es ideal.. se deberia hacer algun wait por alguna variable? con timeout
    // Sleep de 1500 para tomar en cuenta el sleep inicial del coordinator
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await; 

    let mut validator = delivery_builder.get_messages().await;
    validator.show();
    
    assert_eq!(
        validator.len(), 2,
        "Messages sent were 2, since both deliveries inited"
    );

    let first_delivery = deliveries[0].addr.clone();

    let state = DeliveryState::new(None);
    first_delivery.send(PreviousDeliveryState::new(state.clone())).await;

    validator = delivery_builder.get_messages().await;
    
    assert_eq!(
        validator.len(), 1,
        "Messages sent is 1, since only 1 new message was added, the ask for dispatch orders"
    );
}