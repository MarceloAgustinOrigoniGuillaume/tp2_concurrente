use std::env;
use actix::Actor;
use pedidos_rust::actors::comensal::*;
use pedidos_rust::common::interfaz_externa::InterfazExterna;
use pedidos_rust::redirect::redirect_actor::RedirectActor;

use pedidos_rust::net::tcp_listener::MessageListener;
use pedidos_rust::deserial::resolver::ResolverBuilder;


async fn start_interfaz(address: String, ubicacion: (i32, i32)){
    let interfaz = InterfazExterna::new(address.clone(), || {
        Comensal::new(
            address.clone(),
            ubicacion,
            vec![
                RedirectActor::new("127.0.0.1:50050").start(),
                RedirectActor::new("127.0.0.1:50051").start(),
                RedirectActor::new("127.0.0.1:50052").start(),
            ],
        )
    });

    interfaz.listen().await;    
}

async fn start_listeners(address: String, ubicacion: (i32, i32)){

    let dirs_registros = vec!["127.0.0.1:50050", "127.0.0.1:50051", "127.0.0.1:50052"];



    let other_nodes = dirs_registros.iter()
                            .map(|adr| RedirectActor::new(adr).start())
                            .collect::<Vec<_>>();


    let main_actor = Comensal::new(address.clone(), ubicacion, other_nodes).start();

    let mut resolver = ResolverBuilder::new();

    resolver.add_key_message::<InformarRestaurantesCercanosA>("InformarRestaurantesCercanosA");
    //resolver.add_message::<InformarRestaurantesCercanosA>(); // Con el nombre del tipo perse como key.

    let mut listener = MessageListener::with_string(main_actor, &resolver, address);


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
    let ubicacion = (x, y);


    start_listeners(address, ubicacion).await;
    //start_interfaz(address, ubicacion).await;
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
