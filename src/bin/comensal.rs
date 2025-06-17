use actix::Actor;
use pedidos_rust::actors::comensal::{
    Comensal, InformarPedidosDisponibles, InformarRestaurantesCercanosA, Notificar,
};
use pedidos_rust::common::signal_messages::StartActor;
use pedidos_rust::configs::{DEF_CONFIG_FILE, DistributedNodeSpec, get_register_restaurants_nodes};
use pedidos_rust::deserial::resolver::ResolverBuilder;
use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::wrappers::cluster_sender::ClusterSender;
use std::env;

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
    let ubicacion = (x, y);

    match get_register_restaurants_nodes(DEF_CONFIG_FILE.to_string()) {
        Ok(nodes) => {
            start_listeners(address, ubicacion, nodes).await;
        }
        Err(err) => {
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }
    }
}

async fn start_listeners(
    address: String,
    ubicacion: (i32, i32),
    registros_restaurantes: Vec<DistributedNodeSpec>,
) {
    let main_actor = Comensal::new(
        address.clone(),
        ubicacion,
        ClusterSender::new(registros_restaurantes),
        ClusterSender::new(Vec::new()),
    )
    .start();
    main_actor.do_send(StartActor { testing: true });

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<InformarRestaurantesCercanosA>();
    resolver.add_message::<InformarPedidosDisponibles>();
    resolver.add_message::<Notificar>();

    let listener = MessageListener::with_string(main_actor, &resolver, address);

    listener.listen_tcp().await;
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
