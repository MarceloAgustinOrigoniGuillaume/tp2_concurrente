use std::env;
use actix::Actor;

use pedidos_rust::configs::*;

use pedidos_rust::repartidor::actor::DeliveryActor;
use pedidos_rust::repartidor::messages::*;

use pedidos_rust::common::redirect_actor::RedirectActor;

use pedidos_rust::common::streams::MessageListener;
use pedidos_rust::common::streams::ResolverBuilder;

async fn start_listeners(address: String, location: (i32, i32), dirs_registros: Vec<String>){
    let other_nodes = dirs_registros.iter()
                            .map(|adr| RedirectActor::new_string(adr).start())
                            .collect::<Vec<_>>();

    let main_actor = DeliveryActor::new(&address, location, other_nodes).start();

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<PreviousDeliveryState>();
    resolver.add_message::<ListActiveOrders>();
    resolver.add_message::<TakeActionSuccess>();
    resolver.add_message::<TakeActionFailed>();

    // When leader assumes its disonnected tries to check wether it responds.
    resolver.add_message::<DeliveryAliveCheck>();

    


    let listener = MessageListener::with_string(main_actor, &resolver, address);


    listener.listen_tcp().await;
}


// cargo run --bin comensal -- 127.0.0.1:50000 0 0
#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 4 {
        eprintln!("{} <IP:port> <x> <y>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();
    let x = args[2].parse::<i32>().expect("x should be a number");
    let y = args[3].parse::<i32>().expect("y should be a number");
    let location = (x, y);


    match get_delivery_coordinators(DEF_CONFIG_FILE.to_string()) {

        Ok(coordinators)=>{
            println!("COORDINATORS AT INIT {:?}", coordinators);
            let coord_ips = coordinators.iter()
                                .map(|itm| itm.ip.clone())
                                .collect::<Vec<_>>();

            start_listeners(address, location, coord_ips).await;
            //start_listeners(address, coordinators).await;
        },

        Err(err)=>{
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }

    }

}