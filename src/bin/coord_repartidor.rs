use std::env;
use actix::Actor;

use pedidos_rust::repartidor::coordinator::DeliveryCoordinator;
use pedidos_rust::repartidor::messages::*;

use pedidos_rust::repartidor::distributed_manager::DistributedManager;

use pedidos_rust::common::redirect_actor::RedirectActor;


use pedidos_rust::common::streams::MessageListener;
use pedidos_rust::common::streams::ResolverBuilder;

// cargo run --bin coord_repartidor -- 127.0.0.1:50040
// cargo run --bin coord_repartidor -- 127.0.0.1:50041
// cargo run --bin coord_repartidor -- 127.0.0.1:50042

async fn start_listeners(address: String, weight: usize){
    let client_adr = "127.0.0.1:5000".to_string();
    let dirs_registros = vec!["127.0.0.1:50040", "127.0.0.1:50041"];

    //let other_nodes = dirs_registros.iter().filter(|itm| itm.to_string() != address)
    //                        .map(|adr| RedirectActor::new(adr).start())
    //                        .collect::<Vec<_>>();

    let main_actor = DeliveryCoordinator::new(
        DistributedManager::new(address.clone(), weight, dirs_registros)
    ).start();


    // Set up some logic!
    let _ = main_actor.send(DispatchOrder ::new(
        Order::new(&client_adr, (0,0), (2,2))
        )).await;
    let _ = main_actor.send(DispatchOrder ::new(
        Order::new(&client_adr, (0,0), (3,3))
        )).await;

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<RegisterDelivery>();
    resolver.add_message::<TakeOrder>();

    let mut listener = MessageListener::with_string(main_actor, &resolver, address);


    listener.listen_tcp().await;


}





#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() <3 {
        eprintln!("{} <IP:port> <weight:usize>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();
    let weight:usize = match args[2].parse() {
        Ok(vl)=>vl,
        Err(err)=>{
            eprintln!("Invalid weight '{}' {}", args[2], err);
            std::process::exit(1);
        }
    };

    start_listeners(address, weight).await;
}