use std::env;
use actix::{Actor, Addr};


use pedidos_rust::configs::*;

use pedidos_rust::repartidor::coordinator::{DeliveryCoordinator};
use pedidos_rust::repartidor::messages::*;
use pedidos_rust::repartidor::sync_messages::*;



use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::deserial::resolver::ResolverBuilder;


use pedidos_rust::common::distributed_messages::*;
use pedidos_rust::common::distributed_manager::DistributedManager;



// cargo run --bin coord_repartidor -- 127.0.0.1:50040
// cargo run --bin coord_repartidor -- 127.0.0.1:50041
// cargo run --bin coord_repartidor -- 127.0.0.1:50042

async fn mock_data(main_actor: Addr<DeliveryCoordinator>){
    let client_adr = "127.0.0.1:5000".to_string();

    let _ = main_actor.send(DispatchOrder ::new(
        Order::new(&client_adr, (0,0), (2,2))
        )).await;
    let _ = main_actor.send(DispatchOrder ::new(
        Order::new(&client_adr, (0,0), (3,3))
        )).await;    
}

async fn start_listeners(address: String, dirs_registros: Vec<DistributedNodeSpec>){
    //let dirs_registros = vec!["127.0.0.1:50040", "127.0.0.1:50041"];

    let main_actor = DeliveryCoordinator::new(
        DistributedManager::new(address.clone(), dirs_registros)
    ).start();

    // Set up some logic!
    //mock_data(main_actor.clone()).await;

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



    let listener = MessageListener::with_string(main_actor, &resolver, address);


    listener.listen_tcp().await;


}





#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() <2 {
        eprintln!("{} <IP:port>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();
    /*
    let weight:usize = match args[2].parse() {
        Ok(vl)=>vl,
        Err(err)=>{
            eprintln!("Invalid weight '{}' {}", args[2], err);
            std::process::exit(1);
        }
    };
    */

    match get_delivery_coordinators(DEF_CONFIG_FILE.to_string()) {

        Ok(coordinators)=>{
            println!("COORDINATORS AT INIT {:?}", coordinators);
            
            start_listeners(address, coordinators).await;
        },

        Err(err)=>{
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }

    }


}