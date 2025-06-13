use std::env;
use actix::Actor;

use pedidos_rust::configs::*;

use pedidos_rust::wrappers::cluster_sender::ClusterSender;

use pedidos_rust::repartidor::delivery::DeliveryActor;
use pedidos_rust::repartidor::messages::*;


use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::deserial::resolver::ResolverBuilder;

async fn start_listeners(address: String, location: (i32, i32)
                    , backups: Vec<DistributedNodeSpec>
                    , registros_restaurantes: Vec<DistributedNodeSpec>
                    , coordinators_delivery: Vec<DistributedNodeSpec>

                    ){
    println!("Backups AT INIT {:?}", backups);
    println!("registros_restaurantes AT INIT {:?}",registros_restaurantes);
    println!("Deliveries AT INIT {:?}", coordinators_delivery);

    //ClusterSender::new(registros_restaurantes)
    //ClusterSender::new(backups)
    //ClusterSender::new(coordinators_deliveries)

    //let main_actor = DeliveryActor::new(&address, location, ClusterSender::new(dirs_registros)).start();

    //let mut resolver = ResolverBuilder::new();

    //resolver.add_message::<PreviousDeliveryState>();
    //resolver.add_message::<ListActiveOrders>();
    //resolver.add_message::<TakeActionSuccess>();
    //resolver.add_message::<TakeActionFailed>();

    // When leader assumes its disconnected tries to check wether it responds.
    //resolver.add_message::<DeliveryAliveCheck>();
    //resolver.add_message::<NotifyPendingOrder>();


    //let listener = MessageListener::with_string(main_actor, &resolver, address);


    //listener.listen_tcp().await;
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


    match get_all_nodes(DEF_CONFIG_FILE.to_string()) {

        Ok(res)=>{
            start_listeners(address, location, res.0, res.1, res.2).await;
        },

        Err(err)=>{
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }

    }

}