use std::env;
use actix::Actor;

use pedidos_rust::repartidor::coordinator::DeliveryCoordinator;
use pedidos_rust::repartidor::messages::*;

use pedidos_rust::common::redirect_actor::RedirectActor;


use pedidos_rust::common::streams::MessageListener;
use pedidos_rust::common::streams::ResolverBuilder;

// cargo run --bin coord_repartidor -- 127.0.0.1:50040
// cargo run --bin coord_repartidor -- 127.0.0.1:50041
// cargo run --bin coord_repartidor -- 127.0.0.1:50042

async fn start_listeners(address: String){
    
    let dirs_registros = vec!["127.0.0.1:50040"];

    let other_nodes = dirs_registros.iter().filter(|itm| itm.to_string() != address)
                            .map(|adr| RedirectActor::new(adr).start())
                            .collect::<Vec<_>>();

    let main_actor = DeliveryCoordinator::new(other_nodes).start();


    // Set up some logic!
    /*
    main_actor.send(Registrar {
        restaurante: "127.0.0.1:10000".to_string(),
        ubicacion: (0, 0),
    }).await;
    */


    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<RegisterDelivery>();

    let mut listener = MessageListener::with_string(main_actor, &resolver, address);


    listener.listen_tcp().await;


}





#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("{} <IP:port>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();

    start_listeners(address).await;
}