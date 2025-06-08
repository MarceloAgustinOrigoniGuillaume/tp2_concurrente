use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::actors::comensal::InformarRestaurantesCercanosA;

use crate::common::event::Event;
use crate::common::interfaz_externa::EventHandler;
use crate::common::redirect_actor::NotifyRemoteMessage;
use crate::common::redirect_actor::RedirectActor;

pub struct RegistroRestaurantes {
    nodos_registros: Vec<Addr<RedirectActor>>,
    restaurantes: HashMap<String, (i32, i32)>,
}
impl RegistroRestaurantes {
    pub fn new(nodos_registros: Vec<Addr<RedirectActor>>) -> Self {
        Self {
            nodos_registros,
            restaurantes: HashMap::new(),
        }
    }
}
impl Actor for RegistroRestaurantes {
    type Context = Context<Self>;
}

#[derive(Serialize, Deserialize)]
pub struct Registrar {
    pub restaurante: String,
    pub ubicacion: (i32, i32),
}
impl Message for Registrar {
    type Result = ();
}
impl Handler<Registrar> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: Registrar, _ctx: &mut Context<Self>) {
        if self.restaurantes.contains_key(&msg.restaurante) {
            return;
        }

        self.restaurantes
            .insert(msg.restaurante.clone(), msg.ubicacion);
        println!(
            "[RegistroRestaurantes] Se registró el restaurante: {} en la ubicación: {}, {}",
            msg.restaurante, msg.ubicacion.0, msg.ubicacion.1
        );
        self.nodos_registros.iter().for_each(|nodo_registro| {
            nodo_registro.do_send(NotifyRemoteMessage::new(
                "Registrar",
                &Registrar {
                    restaurante: msg.restaurante.clone(),
                    ubicacion: msg.ubicacion.clone(),
                },
            ));
        });
    }
}

#[derive(Serialize, Deserialize)]
pub struct Eliminar {
    pub restaurante: String,
}
impl Message for Eliminar {
    type Result = ();
}
impl Handler<Eliminar> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: Eliminar, _ctx: &mut Context<Self>) {
        if !self.restaurantes.contains_key(&msg.restaurante) {
            return;
        }

        self.restaurantes.remove(&msg.restaurante);
        println!(
            "[RegistroRestaurantes] Se borro el restaurante: {}",
            msg.restaurante
        );
        self.nodos_registros.iter().for_each(|nodo_registro| {
            nodo_registro.do_send(NotifyRemoteMessage::new(
                "Eliminar",
                &Eliminar {
                    restaurante: msg.restaurante.clone(),
                },
            ));
        });
    }
}

#[derive(Serialize, Deserialize)]
pub struct RestaurantesCercanosA {
    pub comensal: String,
    pub ubicacion: (i32, i32),
}
impl Message for RestaurantesCercanosA {
    type Result = ();
}
impl Handler<RestaurantesCercanosA> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: RestaurantesCercanosA, _ctx: &mut Context<Self>) {
        println!(
            "[RegistroRestaurantes] El comensal: {} quiere conocer sus restaurantes mas cercanos",
            msg.comensal
        );
        let restaurantes_cercanos: Vec<String> = self.restaurantes.keys().cloned().collect();
        let comensal = RedirectActor::new_string(&msg.comensal).start();
        comensal.do_send(NotifyRemoteMessage::new(
            "InformarRestaurantesCercanosA",
            &InformarRestaurantesCercanosA {
                restaurantes_cercanos,
            },
        ));
    }
}

impl EventHandler<RegistroRestaurantes> for RegistroRestaurantes {
    fn handle_event(event: Event, actor: &Addr<RegistroRestaurantes>) {
        match event.event_type.as_str() {
            "Registrar" => match event.deserialize_data::<Registrar>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Registro] Error deserializando Registrar: {e}"),
            },
            "Eliminar" => match event.deserialize_data::<Eliminar>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Registro] Error deserializando Eliminar: {e}"),
            },
            "RestaurantesCercanosA" => match event.deserialize_data::<RestaurantesCercanosA>() {
                Ok(msg) => actor.do_send(msg),
                Err(e) => eprintln!("[Registro] Error deserializando RestaurantesCercanosA: {e}"),
            },
            other => eprintln!("[Registro] Evento desconocido: {other}"),
        }
    }
}
