use actix::Actor;
use std::env;

use pedidos_rust::configs::*;
use pedidos_rust::wrappers::cluster_sender::ClusterSender;

use pedidos_rust::actors::gateway_de_pago::Commit;
use pedidos_rust::actors::gateway_de_pago::Deny;
use pedidos_rust::actors::gateway_de_pago::GatewayDePago;
use pedidos_rust::actors::gateway_de_pago::ProcesarPago;
use pedidos_rust::actors::gateway_de_pago::SolicitarPago;
use pedidos_rust::actors::nodo_backup::{
    Eliminar as EliminarNodoBackup, Guardar, InicializarRestauranteBackup,
    ReplicarEliminacionDePedido,
};
use pedidos_rust::actors::registro_restaurantes::Eliminar as EliminarRegistroRestaurantes;
use pedidos_rust::actors::restaurante::{
    AceptarPago, NuevoPedido, PedidosDisponibles, ProcesarPedido, RechazarPago, Restaurante,
    RestaurarEstado,
};
use pedidos_rust::deserial::resolver::ResolverBuilder;
use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::repartidor::messages::DeliveryAliveCheck;

async fn start_listeners(address: String, registros_restaurantes: Vec<DistributedNodeSpec>) {
    println!(
        "Registros de restaurantes AT INIT {:?}",
        registros_restaurantes
    );

    let main_actor = GatewayDePago::new(
        address.clone(),
        ClusterSender::new(registros_restaurantes.clone()),
        ClusterSender::new(Vec::new()),
    )
    .start();

    let mut resolver = ResolverBuilder::new();

    resolver.add_message::<SolicitarPago>();
    resolver.add_message::<ProcesarPago>();
    resolver.add_message::<Commit>();
    resolver.add_message::<Deny>();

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

    match get_all_nodes(DEF_CONFIG_FILE.to_string()) {
        Ok(res) => {
            start_listeners(address, res.1).await;
        }
        Err(err) => {
            eprintln!("Error loading configs {}", err);
            std::process::exit(1);
        }
    }
}
