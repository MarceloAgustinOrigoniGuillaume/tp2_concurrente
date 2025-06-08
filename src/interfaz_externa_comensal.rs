use crate::comensal::Comensal;
use crate::comensal::InformarRestaurantesCercanosA;
use crate::comensal::InformarPedidosDisponibles;
use crate::comensal::Notificar;
use crate::common::redirect_actor::RedirectActor;
use tokio::net::TcpListener;
use actix::prelude::*;
use crate::common::event::Event;

pub struct InterfazExternaComensal {
    address: String,
    comensal: Addr<Comensal>
}
impl InterfazExternaComensal {
    pub fn new(address: String, ubicacion: (i32, i32)) -> Self {
        let comensal = Comensal::new(
            address.clone(),
            ubicacion,
            vec![
                RedirectActor::new("127.0.0.1:50050").start(),
                RedirectActor::new("127.0.0.1:50051").start(),
                RedirectActor::new("127.0.0.1:50052").start()
            ],
        )
        .start();
        Self {
            address: address,
            comensal
        }
    }

    pub async fn listen(&self) {
        let listener = TcpListener::bind(&self.address).await.expect("[InterfazExterna] Error al bindear puerto");
        println!("[InterfazExterna] Escuchando en {}", self.address);
        loop {
            let (mut socket, _) = listener.accept().await.expect("[InterfazExterna] Fallo al aceptar conexión");
            let comensal = self.comensal.clone();

            tokio::spawn(async move {
                loop {
                    match Event::read_from(&mut socket).await {
                        Ok(event) => {
                            Self::handle_event(event, &comensal);
                        }
                        Err(e) => {
                            eprintln!("[InterfazExterna] Error {e} al leer evento");
                            break;
                        }
                    }
                }
            });
        }
    }

    fn handle_event(event: Event, comensal: &Addr<Comensal>) {
        match event.event_type.as_str() {
            "InformarRestaurantesCercanosA" => match event.deserialize_data::<InformarRestaurantesCercanosA>() {
                Ok(msg) => comensal.do_send(msg),
                Err(e) => println!("[InterfazExterna] Error al deserializar InformarRestaurantesCercanosA: {e}"),
            },
            "InformarPedidosDisponibles" => match event.deserialize_data::<InformarPedidosDisponibles>() {
                Ok(msg) => comensal.do_send(msg),
                Err(e) => println!("[InterfazExterna] Error al deserializar InformarPedidosDisponibles: {e}"),
            },
            "Notificar" => match event.deserialize_data::<Notificar>() {
                Ok(msg) => comensal.do_send(msg),
                Err(e) => println!("[InterfazExterna] Error al deserializar Notificar: {e}"),
            },
            other => println!("[InterfazExterna] Mensaje desconocido: {}", other),
        }
    }
}
