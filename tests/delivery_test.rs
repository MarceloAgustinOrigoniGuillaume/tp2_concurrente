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
    }, names).unwrap();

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
async fn test_builder_creation_two_actor_types() {

    let tracker = MessageTracker::new().start();

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<TakeActionFailed>();
    
    let mut builder: ActorBuilder<DeliveryActor> = ActorBuilder::new(tracker.clone(), resolver);//

    let names= vec!["DeliveryActor-1", "DeliveryActor-2"];

    let actors = builder.create_actors(|index, name, redirector| {
        let sender = cluster_sender::ClusterSender::new_mock(redirector);//cluster_sender::ClusterSender::new_mock(redirector);

        let pos: i32 = index.try_into().unwrap();

        DeliveryActor::new(&name, (pos, pos), sender).start()
    }, names).unwrap();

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



/*
#[test]
fn integration_simple_processing_few_games() {
    let (res_languages, res_games) =
        processing::process_files(&"./test_inputs/simple_output".to_string(), 1);
    let out = processing::create_json_obj(&res_languages, &res_games);

    let res =
        json_compare::compare_json_to_files(&out, &"./test_outputs/simple_output.json".to_string());
    assert!(
        res.is_none(),
        "Expected no differences between given and expected jsons, but differences were found."
    );
}

#[test]
fn integration_time_comparison() {
    let (res_languages, res_games) =
        processing::process_files(&"./test_inputs/small_run".to_string(), 2);
    let out = processing::create_json_obj(&res_languages, &res_games);

    let res =
        json_compare::compare_json_to_files(&out, &"./test_outputs/small_run.json".to_string());
    assert!(
        res.is_none(),
        "Expected no differences between given and expected jsons, but differences were found."
    );
}

#[test]
fn simple_integrity_comparison() {
    let path_input = &"./test_inputs/simple_output".to_string();
    let (res_languages, res_games) = processing::process_files(path_input, 1);
    let (res_languages2, res_games2) = processing::process_files(path_input, 2);
    let out = processing::create_json_obj(&res_languages, &res_games);
    let out2 = processing::create_json_obj(&res_languages2, &res_games2);

    let res = json_compare::compare_json_objs(&out, &out2);
    assert!(
        res.is_none(),
        "Expected no differences between results given by 1/2 threads, but differences were found."
    );
}

#[test]
fn simple_lexicoordering_20_times() {
    let path_input = &"./test_inputs/lexico_output".to_string();
    let (res_languages, res_games) = processing::process_files(path_input, 1);
    let out = processing::create_json_obj(&res_languages, &res_games);

    for i in 0..20 {
        let (res_languages2, res_games2) = processing::process_files(path_input, 2);
        let out2 = processing::create_json_obj(&res_languages2, &res_games2);

        let res = json_compare::compare_json_objs(&out, &out2);
        assert!(
            res.is_none(),
            "Expected no differences between results given by 1/2 threads, but differences were found. at iter {}",
            i + 1
        );
    }
}
*/