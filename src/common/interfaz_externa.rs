use actix::prelude::*;
use tokio::net::TcpListener;

use crate::common::event::Event;

pub trait EventHandler<T: Actor> {
    fn handle_event(event: Event, actor: &Addr<T>);
}

pub struct InterfazExterna<T: Actor + EventHandler<T>> {
    address: String,
    actor: Addr<T>,
}
impl<T> InterfazExterna<T>
where
    T: Actor<Context = Context<T>> + EventHandler<T>,
{
    pub fn new<F>(address: String, actor_constructor: F) -> Self
    where
        F: FnOnce() -> T,
    {
        let actor = actor_constructor().start();
        Self { address, actor }
    }

    pub async fn listen(&self) {
        let listener = TcpListener::bind(&self.address)
            .await
            .expect("[InterfazExterna] Error al bindear puerto");
        println!("[InterfazExterna] Escuchando en {}", self.address);
        loop {
            let (mut socket, _) = listener
                .accept()
                .await
                .expect("[InterfazExterna] Fallo al aceptar conexión");
            let actor = self.actor.clone();

            tokio::spawn(async move {
                loop {
                    match Event::read_from(&mut socket).await {
                        Ok(event) => {
                            Self::handle_event(event, &actor);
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

    fn handle_event(event: Event, actor: &Addr<T>)
    where
        T: Actor,
        T: EventHandler<T>,
    {
        T::handle_event(event, actor);
    }
}
