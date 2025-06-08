use std::env;
use actix::Actor;
use pedidos_rust::actors::registro_restaurantes::RegistroRestaurantes;
use pedidos_rust::common::interfaz_externa::InterfazExterna;
use pedidos_rust::common::redirect_actor::RedirectActor;

// cargo run --bin registro_restaurantes -- 127.0.0.1:50050
// cargo run --bin registro_restaurantes -- 127.0.0.1:50051
// cargo run --bin registro_restaurantes -- 127.0.0.1:50052


async fn start_intefaz(address: String){
    let interfaz = InterfazExterna::new(address.clone(), || {
        RegistroRestaurantes::new(vec![
            RedirectActor::new("127.0.0.1:50050").start(),
            RedirectActor::new("127.0.0.1:50051").start(),
            RedirectActor::new("127.0.0.1:50052").start(),
        ])
    });

    interfaz.listen().await;
}


#[actix::main]
async fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("{} <IP:port>", args[0]);
        std::process::exit(1);
    }
    let address = args[1].clone();

    start_intefaz(address).await;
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
