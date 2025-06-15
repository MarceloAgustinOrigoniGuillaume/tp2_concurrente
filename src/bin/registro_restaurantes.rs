use std::env;
use actix::Actor;
use pedidos_rust::actors::registro_restaurantes::{RegistroRestaurantes, RestaurarEstado, RestaurarOInicializarEstado, Registrar, Eliminar, RestaurantesCercanosA};
use pedidos_rust::common::signal_messages::StartActor;
use pedidos_rust::configs::{DEF_CONFIG_FILE, get_register_restaurants_nodes, parse_nodes_spec, DistributedNodeSpec};
use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::deserial::resolver::ResolverBuilder;
use pedidos_rust::wrappers::distributed_cluster_sender::DistributedClusterSender;
use pedidos_rust::wrappers::cluster_sender::ClusterSender;

// cargo run --bin registro_restaurantes -- 127.0.0.1:50050
// cargo run --bin registro_restaurantes -- 127.0.0.1:50051
// cargo run --bin registro_restaurantes -- 127.0.0.1:50052
#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("{} <IP:port>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();

    match get_register_restaurants_nodes(DEF_CONFIG_FILE.to_string()) {
        Ok(nodes)=>{
            match start_listeners(address, &nodes).await {
                Ok(_) => println!("Gracefully finished RegistroRestaurantes"), 
                Err(err)=>{
                    eprintln!("Error at run RegistroRestaurantes {}", err);
                    let valid_ips = nodes.iter().map(|itm| itm.ip.clone()).collect::<Vec<_>>();
                    println!("Valid IPS {:?}", valid_ips);
                }
            }
        },

        Err(err)=>{
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }
    }
}

async fn start_listeners(address: String, nodos_registros_restaurantes: &Vec<DistributedNodeSpec>) -> Result<(), String> {
    let (_index, addresses) = parse_nodes_spec(&address, nodos_registros_restaurantes)?;

    let main_actor = RegistroRestaurantes::new(
            address.clone(),
            DistributedClusterSender::new(addresses),
            ClusterSender::new(Vec::new())
        ).start();
    main_actor.do_send(StartActor { testing: true });

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<RestaurarEstado>();
    resolver.add_message::<RestaurarOInicializarEstado>();
    resolver.add_message::<Registrar>();
    resolver.add_message::<Eliminar>();
    resolver.add_message::<RestaurantesCercanosA>();

    let listener = MessageListener::with_string(main_actor, &resolver, address);

    listener.listen_tcp().await;

    Ok(())
}

/*

Comensal                127.0.0.1:50000
Comensal                127.0.0.1:50001
Comensal                127.0.0.1:50002

Restaurante             127.0.0.1:50010
Restaurante             127.0.0.1:50011
Restaurante             127.0.0.1:50012

Repartidor              127.0.0.1:50020
Repartidor              127.0.0.1:50021
Repartidor              127.0.0.1:50022

GatewayDePago           127.0.0.1:50030

NodoCoordinador         127.0.0.1:50040
NodoCoordinador         127.0.0.1:50041
NodoCoordinador         127.0.0.1:50042

RegistroRestaurantes    127.0.0.1:50050
RegistroRestaurantes    127.0.0.1:50051
RegistroRestaurantes    127.0.0.1:50052

NodoBackup              127.0.0.1:50060
NodoBackup              127.0.0.1:50061
NodoBackup              127.0.0.1:50062

*/
