use actix::prelude::*;

use pedidos_rust::testing::actor_builder::*;
use pedidos_rust::testing::message_tracker::MessageTracker;
use pedidos_rust::testing::shortcuts::backup::*;
use pedidos_rust::testing::shortcuts::comensal::*;
use pedidos_rust::testing::shortcuts::restaurante::*;

use pedidos_rust::common::distributed_messages::*;
use pedidos_rust::actors::nodo_backup::*;
use pedidos_rust::actors::nodo_backup::{NodoBackup, TIMEOUT_FOR_LEADER_HEARTBEAT};
use pedidos_rust::redirect::messages::UnicastMessage;
use pedidos_rust::testing::actor_messages::EventValidator;

fn is_election_message(entry: &EventValidator, name : &String, weight: usize) -> bool{
    if entry.has_type::<ElectionMessage>() {
        entry.type_is::<ElectionMessage>();
        if let Some(msg) = entry.deserial::<ElectionMessage>() {
            assert_eq!(
                msg.address, *name,
                "address/name is not right"
            );
            assert_eq!(msg.number, weight, "weight is not right");
        }    

        return true;
    }
    return false;
}

fn verify_ack_messages(first_ack: &EventValidator, second_ack: &EventValidator,
    target_first:usize, target_second:usize){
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
async fn eleccion_de_lider() {
    let tracker = MessageTracker::new().start();

    let mut backup_builder = get_simple_backup_builder(tracker.clone());

    let mut restaurant_builder = get_simple_restaurant_builder(tracker.clone());
    let mut registro_restaurants_builder =
        get_simple_registro_restaurantes_builder(tracker.clone());

    let mut backups = generate_n_backup_actors(
        3,
        &mut backup_builder,
        &mut registro_restaurants_builder,
        &mut restaurant_builder,
    )
    .unwrap();

    ActorBuilder::<NodoBackup>::do_start_actor(&backups[0]);
    ActorBuilder::<NodoBackup>::do_start_actor(&backups[1]);
    
    ActorBuilder::<NodoBackup>::start_actor(&backups[2]).await;

    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    ActorBuilder::<NodoBackup>::do_stop_actor(&mut backups[0]);
    ActorBuilder::<NodoBackup>::do_stop_actor(&mut backups[1]);
    ActorBuilder::<NodoBackup>::stop_actor(&mut backups[2], 100).await;

    let validator = backup_builder.get_messages().await;

    let first_backup_msgs = validator.with_filter_src(&backups[0].name);
    let second_backup_msgs = validator.with_filter_src(&backups[1].name);
    let mut third_backup_msgs = validator.with_filter_src(&backups[2].name);

    let mut hearbeats_count = third_backup_msgs.len();
    third_backup_msgs = third_backup_msgs.with_filter_by(|entry| !entry.has_type::<LeaderHearbeat>());

    hearbeats_count = hearbeats_count -third_backup_msgs.len();



    println!("------------- FIRST BACKUP");
    first_backup_msgs.show();

    println!("------------- SECOND BACKUP");
    second_backup_msgs.show();

    println!("------------- THIRD BACKUP");
    third_backup_msgs.show();

    let count_new_leaders = validator
        .iter()
        .filter(|entry| entry.has_type::<NewLeaderMessage>())
        .count();
    assert_eq!(count_new_leaders, 1, "Only 1 NewLeaderMessage was sent.");

    assert_eq!(
        first_backup_msgs.len(),
        2,
        "First Backup lesser weight should have sent 2 messages, [RegisterNode, StartElection]"
    );

    assert_eq!(
        second_backup_msgs.len(),
        3,
        "Second Backup should have sent 3 messages, [RegisterNode, StartElection, Ack]"
    );

    assert_eq!(
        third_backup_msgs.len(), 5,
        "First Backup lesser weight should have sent 6 messages, [RegisterNode, StartElection, 2 ACKS, NewLeader]"
    );

    assert!(hearbeats_count> 0 , "Leader sent a heartbeat");

    third_backup_msgs.assert(0, |entry| {
        // First message from delivery
        entry.type_is::<RegistrarNodoBackup>();
        if let Some(msg) = entry.deserial::<RegistrarNodoBackup>() {
            assert_eq!(
                msg.address, backups[2].name,
                "address/name is not right"
            );
        }
    });


    let mut messages = Vec::new();

    messages.push(third_backup_msgs.get_ref(1));
    messages.push(third_backup_msgs.get_ref(2));
    messages.push(third_backup_msgs.get_ref(3));

    let acks = messages.iter().filter(|itm| !is_election_message(itm, &backups[2].name, 2)).collect::<Vec<_>>();

    assert!(acks.len() == 2, "There should be an election message on the third backup first three messages");

    verify_ack_messages(acks[0], acks[1], 0, 1);

    third_backup_msgs.assert(4, |entry| {
        entry.type_is::<NewLeaderMessage>();
        if let Some(msg) = entry.deserial::<NewLeaderMessage>() {
            assert_eq!(
                msg.address, backups[2].name,
                "address/name is not right"
            );
        }
    });
}

#[actix_rt::test]
async fn re_eleccion_luego_de_que_se_cae_el_nodo_lider() {
    let tracker = MessageTracker::new().start();

    let mut backup_builder = get_simple_backup_builder(tracker.clone());

    let mut restaurant_builder = get_simple_restaurant_builder(tracker.clone());
    let mut registro_restaurants_builder =
        get_simple_registro_restaurantes_builder(tracker.clone());

    let mut backups = generate_n_backup_actors(
        3,
        &mut backup_builder,
        &mut registro_restaurants_builder,
        &mut restaurant_builder,
    )
    .unwrap();

    ActorBuilder::<NodoBackup>::do_start_actor(&backups[1]);
    ActorBuilder::<NodoBackup>::do_start_actor(&backups[0]);
    ActorBuilder::<NodoBackup>::start_actor(&backups[2]).await;
    
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let _ = backup_builder.get_messages().await;

    // Kill the actual leader.
    ActorBuilder::<NodoBackup>::stop_actor(&mut backups[2], 100).await;

    tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_FOR_LEADER_HEARTBEAT* 6)).await;

    let validator = backup_builder.get_messages().await;

    let first_backup_msgs = validator.with_filter_src(&backups[0].name);
    let second_backup_msgs = validator.with_filter_src(&backups[1].name);
    let mut third_backup_msgs = validator.with_filter_src(&backups[2].name);
    third_backup_msgs = third_backup_msgs.with_filter_by(|entry| !entry.has_type::<LeaderHearbeat>());

    println!("------------- FIRST BACKUP");
    first_backup_msgs.show();

    println!("------------- SECOND BACKUP");
    second_backup_msgs.show();

    println!("------------- THIRD BACKUP");
    third_backup_msgs.show();

    assert_eq!(
        third_backup_msgs.len(),
        0,
        "Prev Leader should not have sent anything"
    );

    let count_new_leaders = validator
        .iter()
        .filter(|entry| entry.has_type::<NewLeaderMessage>())
        .count();
    assert_eq!(count_new_leaders, 1, "Only 1 NewLeaderMessage was sent.");

    assert_eq!(
        first_backup_msgs.len(),
        1,
        "First Backup lesser weight should have sent 1 message, [StartElection]"
    );

    assert_eq!(
        second_backup_msgs.len(),
        4,
        "Second Backup should have sent 4 messages, [StartElection, Ack, NewLeaderMessage, Heartbeat]"
    );

    let election_message = second_backup_msgs.get_ref(0);
    let first_ack = second_backup_msgs.get_ref(1);

    if election_message.has_type::<ElectionMessage>() {
        election_message.type_is::<ElectionMessage>();
        if let Some(msg) = election_message.deserial::<ElectionMessage>() {
            assert_eq!(
                msg.address, backups[1].name,
                "address/name is not right"
            );
            assert_eq!(msg.number, 1, "weight is not right");
        }

        first_ack.type_is::<AckMessage>();
        let target_first_node = UnicastMessage::name_type(0);

        assert!(
            first_ack.has_target_str(&target_first_node),
            "First ack and Second ack did not give an ack to both first node and second node."
        );
    } else {
        first_ack.type_is::<ElectionMessage>();
        if let Some(msg) = first_ack.deserial::<ElectionMessage>() {
            assert_eq!(
                msg.address, backups[1].name,
                "address/name is not right"
            );
            assert_eq!(msg.number, 1, "weight is not right");
        }

        election_message.type_is::<AckMessage>();
        let target_first_node = UnicastMessage::name_type(0);

        assert!(
            election_message.has_target_str(&target_first_node),
            "First ack and Second ack did not give an ack to both first node and second node."
        );

    }



    second_backup_msgs.assert(2, |entry| {
        entry.type_is::<NewLeaderMessage>();
        if let Some(msg) = entry.deserial::<NewLeaderMessage>() {
            assert_eq!(
                msg.address, backups[1].name,
                "address/name is not right"
            );
        }
    });

    second_backup_msgs.assert(3, |entry| {
        entry.type_is::<LeaderHearbeat>();
        if let Some(msg) = entry.deserial::<LeaderHearbeat>() {
            assert_eq!(
                msg.address, backups[1].name,
                "address/name is not right"
            );
        }
    });
}