use actix::Actor;
use std::env;

use pedidos_rust::configs::*;
use pedidos_rust::wrappers::cluster_sender::ClusterSender;

use pedidos_rust::deserial::resolver::ResolverBuilder;
use pedidos_rust::net::tcp_listener::MessageListener;

use pedidos_rust::actors::nodo_backup::{
    Eliminar as EliminarNodoBackup, Guardar, InicializarRestauranteBackup,
    ReplicarEliminacionDePedido,
};
use pedidos_rust::actors::registro_restaurantes::Eliminar as EliminarRegistroRestaurantes;
use pedidos_rust::actors::restaurante::{
    AceptarPago, NuevoPedido, PedidosDisponibles, ProcesarPedido, RechazarPago, Restaurante,
    RestaurarEstado,
};
use pedidos_rust::repartidor::messages::DeliveryAliveCheck;

async fn start_listeners(
    address: String,
    location: (i32, i32),
    backups: Vec<DistributedNodeSpec>,
    registros_restaurantes: Vec<DistributedNodeSpec>,
    coordinators_delivery: Vec<DistributedNodeSpec>,
    gateway: Vec<DistributedNodeSpec>,
) {
    println!("Backups AT INIT {:?}", backups);
    println!(
        "Registros de restaurantes AT INIT {:?}",
        registros_restaurantes
    );
    println!("Deliveries AT INIT {:?}", coordinators_delivery);

    let main_actor = Restaurante::new(
        address.clone(),
        location,
        vec![1, 2, 3],
        ClusterSender::new(registros_restaurantes.clone()),
        ClusterSender::new(backups.clone()),
        ClusterSender::new(coordinators_delivery.clone()),
        ClusterSender::new(gateway.clone()),
        ClusterSender::new(Vec::new()),
    )
    .start();

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<RestaurarEstado>();
    //resolver.add_message::<Guardar>();
    //resolver.add_message::<EliminarNodoBackup>();

    resolver.add_message::<PedidosDisponibles>();
    resolver.add_message::<NuevoPedido>();
    resolver.add_message::<ProcesarPedido>();
    resolver.add_message::<AceptarPago>();
    resolver.add_message::<RechazarPago>();

    let listener = MessageListener::with_string(main_actor, &resolver, address);

    listener.listen_tcp().await;
}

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
        Ok(res) => {
            start_listeners(address, location, res.0, res.1, res.2, res.3).await;
        }
        Err(err) => {
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }
    }
}
