use pedidos_rust::interfaz_externa_comensal::{InterfazExternaComensal};

#[actix::main]
async fn main() {
    InterfazExternaComensal::new("127.0.0.1:50000".to_string(), (0, 0)).listen().await;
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