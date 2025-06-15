use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Serialize, Deserialize};
use std::collections::HashMap;

use crate::actors::comensal::InformarRestaurantesCercanosA;


use crate::deserial::event::Event;

use crate::redirect::messages::AnycastMessage;
use crate::wrappers::distributed_cluster_sender::DistributedClusterSender;
use crate::wrappers::cluster_sender::ClusterSender;

pub struct RegistroRestaurantes {
    nodos_registros: DistributedClusterSender,
    sender_by_ip: ClusterSender,
    restaurantes: HashMap<String, (i32, i32)>,
}
impl RegistroRestaurantes {
    pub fn new(nodos_registros: DistributedClusterSender, sender_by_ip: ClusterSender) -> Self {
        Self {
            nodos_registros,
            restaurantes: HashMap::new(),
            sender_by_ip: sender_by_ip
        }
    }
}
impl Actor for RegistroRestaurantes {
    type Context = Context<Self>;
}

#[derive(Message,Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Registrar {
    pub restaurante: String,
    pub ubicacion: (i32, i32),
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
        self.nodos_registros.do_send_all(
                &Registrar {
                    restaurante: msg.restaurante.clone(),
                    ubicacion: msg.ubicacion,
                }
            );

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

        self.nodos_registros.do_send_all(
                &Eliminar {
                    restaurante: msg.restaurante.clone(),
                }
            );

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


        self.sender_by_ip.do_send_to(&msg.comensal, 
            &InformarRestaurantesCercanosA {
                restaurantes_cercanos,
            });
    }
}