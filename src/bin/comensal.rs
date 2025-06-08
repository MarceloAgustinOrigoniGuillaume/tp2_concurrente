use actix::Actor;
use pedidos_rust::actors::comensal::Comensal;
use pedidos_rust::common::interfaz_externa::InterfazExterna;
use pedidos_rust::common::redirect_actor::RedirectActor;

#[actix::main]
async fn main() {
    let address = "127.0.0.1:50000".to_string();
    let ubicacion = (0, 0);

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
