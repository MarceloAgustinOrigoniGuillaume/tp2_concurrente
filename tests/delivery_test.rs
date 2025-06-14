//use pedidos_rust::json_compare;
use actix::prelude::*;

use pedidos_rust::wrappers::cluster_sender;
use pedidos_rust::repartidor::delivery::DeliveryActor;
use pedidos_rust::repartidor::messages::*;

use pedidos_rust::deserial::event::Event;
use pedidos_rust::testing::distributed_cluster_sender::DistributedClusterSender;

use pedidos_rust::testing::actor_messages::*;
use pedidos_rust::testing::message_validator::MessageValidator;

//use pedidos_rust::testing::redirect::simple_redirector::SimpleRedirector;

use pedidos_rust::testing::message_tracker::MessageTracker;
use pedidos_rust::deserial::resolver::*;


//use pedidos_rust::testing::actor_tracker_redirector::ActorTrackerRedirector;
use pedidos_rust::testing::actor_builder::*;

use pedidos_rust::testing::shortcuts::*;



use std::sync::{Arc, Mutex};

#[test]
fn simple_test_mock_class() {
    let dist_sender = DistributedClusterSender::new_mock();
    assert!(
        dist_sender.addr_len() == 1,
        "ADDR LEN == 3"
    );
}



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
async fn test_simple_delivery_initialization_is_redirected() {

    //let tracker = MessageTracker::new().start();

    
    //let mut coordination_builder = get_simple_delivery_builder(tracker.clone());
    //let coordinators= vec!["CoordDeliveries-1", "CoordDeliveries-2"];
    
}







/*

#[actix_rt::test]
async fn unit_test_new_delivery_registration() {

    let tracker = MessageTracker::new().start();
    let cloned_tracker = tracker.clone();

    let mock_sender = cluster_sender::ClusterSender::new_mock(
            Box::new(
                    move |event: Event| {
                        cloned_tracker.do_send(EventMessage{event: event});
                    }
            )
        );

    let address = "Paseo Colon".to_string();

    let delivery = DeliveryActor::new(&address, (2, 2), mock_sender).start();

    let state = DeliveryState::new(None);
    
    // No es ideal.. se deberia hacer algun wait por alguna variable? con timeout
    tokio::time::sleep(std::time::Duration::from_millis(100)).await; 
    delivery.send(PreviousDeliveryState::new(state.clone())).await;


    let messages = MessageValidator::from((tracker.send(GetCheckpoint{}).await)
                    .expect("Mailbox was not full, and you should be able to get the current messages"));
    
    let req = messages.get(0);
    req.type_is::<RegisterDelivery>();
    
    if let Some(msg) = req.deserial::<RegisterDelivery>() {
        assert_eq!(msg.address, address, "address is not right");
        assert_eq!(msg.location, (2,2), "location is not right");
    }

    messages.get(1).type_is::<AskCurrentOrders>();

    assert!(
        messages.len() == 2,
        "Messages sent are a total of 2"
    );

}

// Version Con mutex... usando otra clase no el actor. 
#[actix_rt::test]
async fn unit_test_delivery_sends_register() {

    let tracker = Arc::new(Mutex::new(MessageTracker::new()));


    let cloned_tracker = Arc::clone(&tracker);


    let mock_sender = cluster_sender::ClusterSender::new_mock(
            Box::new(
                    move |event: Event| {
                        println!("[MESSAGE TRACKING] New message of type {} :: data {}", event.event_type , event.data);
                        let mut data = cloned_tracker.lock().unwrap();    
                        data.push(event);
                    }

            )
        );


    let address = "Paseo Colon".to_string();

    let delivery = DeliveryActor::new(&address, (2, 2), mock_sender).start();

    let state = DeliveryState::new(None);
    delivery.send(PreviousDeliveryState::new(state.clone())).await;
    let new_tracker = tracker.lock().unwrap();    
    assert!(
        new_tracker.len() == 2,
        "Messages sent are a total of 2"
    );

    assert!(
        new_tracker.len() == 5,
        "Messages sent are a total of 5"
    );


}

*/