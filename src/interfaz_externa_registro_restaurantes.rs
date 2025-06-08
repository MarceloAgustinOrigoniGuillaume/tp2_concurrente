use crate::registro_restaurantes::RegistroRestaurantes;
use crate::registro_restaurantes::Registrar;
use crate::registro_restaurantes::Eliminar;
use crate::registro_restaurantes::RestaurantesCercanosA;
use crate::common::redirect_actor::RedirectActor;
use tokio::net::TcpListener;
use actix::prelude::*;
use crate::common::event::Event;

pub struct InterfazExternaRegistroRestaurantes {
    address: String,
    registro_restaurantes: Addr<RegistroRestaurantes>
}
impl InterfazExternaRegistroRestaurantes {
    pub fn new(address: String) -> Self {
        let registro_restaurantes = RegistroRestaurantes::new(
            vec![
                RedirectActor::new("127.0.0.1:50050").start(),
                RedirectActor::new("127.0.0.1:50051").start(),
                RedirectActor::new("127.0.0.1:50052").start()
            ],
        )
        .start();
        Self {
            address: address,
            registro_restaurantes
        }
    }

    pub async fn listen(&self) {
        let listener = TcpListener::bind(&self.address).await.expect("[InterfazExterna] Error al bindear puerto");
        println!("[InterfazExterna] Escuchando en {}", self.address);
        loop {
            let (mut socket, _) = listener.accept().await.expect("[InterfazExterna] Fallo al aceptar conexión");
            let registro_restaurantes = self.registro_restaurantes.clone();

            tokio::spawn(async move {
                loop {
                    match Event::read_from(&mut socket).await {
                        Ok(event) => {
                            Self::handle_event(event, &registro_restaurantes);
                        }
                        Err(e) => {
                            eprintln!("[InterfazExterna] Error al leer evento: {e}");
                            break;
                        }
                    }
                }
            });
        }
    }

    fn handle_event(event: Event, registro_restaurantes: &Addr<RegistroRestaurantes>) {
        match event.event_type.as_str() {
            "Registrar" => match event.deserialize_data::<Registrar>() {
                Ok(msg) => registro_restaurantes.do_send(msg),
                Err(e) => println!("[InterfazExterna] Error al deserializar Registrar: {e}"),
            },
            "Eliminar" => match event.deserialize_data::<Eliminar>() {
                Ok(msg) => registro_restaurantes.do_send(msg),
                Err(e) => println!("[InterfazExterna] Error al deserializar Eliminar: {e}"),
            },
            "RestaurantesCercanosA" => match event.deserialize_data::<RestaurantesCercanosA>() {
                Ok(msg) => registro_restaurantes.do_send(msg),
                Err(e) => println!("[InterfazExterna] Error al deserializar RestaurantesCercanosA: {e}"),
            },
            other => println!("[InterfazExterna] Mensaje desconocido: {}", other),
        }
    }
}
