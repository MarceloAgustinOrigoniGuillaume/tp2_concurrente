use actix::Actor;
use std::env;

use pedidos_rust::configs::*;

use pedidos_rust::repartidor::coordinator::DeliveryCoordinator;
use pedidos_rust::repartidor::messages::*;
use pedidos_rust::repartidor::sync_messages::*;

use pedidos_rust::deserial::resolver::ResolverBuilder;

use pedidos_rust::common::distributed_manager::DistributedManager;
use pedidos_rust::common::distributed_messages::*;

use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::wrappers::cluster_sender::ClusterSender;
use pedidos_rust::wrappers::distributed_cluster_sender::DistributedClusterSender;

// cargo run --bin coord_repartidor -- 127.0.0.1:50040
// cargo run --bin coord_repartidor -- 127.0.0.1:50041
// cargo run --bin coord_repartidor -- 127.0.0.1:50042

async fn start_listeners(
    address: String,
    dirs_registros: &[DistributedNodeSpec],
) -> Result<(), String> {
    //let dirs_registros = vec!["127.0.0.1:50040", "127.0.0.1:50041"];

    let (index, addresses) = parse_nodes_spec(&address, dirs_registros)?;

    let main_actor = DeliveryCoordinator::new(
        DistributedManager::new(
            &dirs_registros[index],
            index,
            DistributedClusterSender::new(addresses),
        ),
        ClusterSender::new(Vec::new()),
    )
    .start();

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

    Ok(())
}

#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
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
        Ok(coordinators) => match start_listeners(address, &coordinators).await {
            Ok(_) => {
                println!("Gracefully finished coordinator");
            }
            Err(err) => {
                eprintln!("Error at run coordinator {}", err);

                let valid_ips = coordinators
                    .iter()
                    .map(|itm| itm.ip.clone())
                    .collect::<Vec<_>>();
                println!("Valid IPS {:?}", valid_ips);
            }
        },

        Err(err) => {
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }
    }
}
