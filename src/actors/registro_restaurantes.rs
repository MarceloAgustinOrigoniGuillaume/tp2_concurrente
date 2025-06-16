use crate::actors::comensal::InformarRestaurantesCercanosA;
use crate::common::signal_messages::{StartActor, StopActor};
use crate::wrappers::cluster_sender::ClusterSender;
use crate::wrappers::distributed_cluster_sender::DistributedClusterSender;
use actix::{Actor, Context, Handler, Message,ActorContext};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub struct RegistroRestaurantes {
    address: String,
    nodos_registros: DistributedClusterSender,
    comensal: ClusterSender,
    restaurantes: HashMap<String, (i32, i32)>,
}
impl RegistroRestaurantes {
    pub fn new(
        address: String,
        nodos_registros: DistributedClusterSender,
        comensal: ClusterSender,
    ) -> Self {
        Self {
            address,
            nodos_registros,
            restaurantes: HashMap::new(),
            comensal,
        }
    }
}
impl Actor for RegistroRestaurantes {
    type Context = Context<Self>;
    fn stopped(&mut self, _ctx: &mut Self::Context) {
        self.nodos_registros.on_stop(&self.address);
    }


}

impl Handler<StartActor> for RegistroRestaurantes {
    type Result = ();
    fn handle(&mut self, _msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        self.nodos_registros
            .do_send_all(&RestaurarOInicializarEstado {
                nodo_registro: self.address.clone(),
            });
    }
}

impl Handler<StopActor> for RegistroRestaurantes {
    type Result = ();
    fn handle(&mut self, _msg: StopActor, ctx: &mut Context<Self>) -> Self::Result {
        ctx.stop();
    }
}



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RestaurarOInicializarEstado {
    pub nodo_registro: String,
}
impl Handler<RestaurarOInicializarEstado> for RegistroRestaurantes {
    type Result = ();
    fn handle(&mut self, msg: RestaurarOInicializarEstado, _ctx: &mut Context<Self>) {
        let registro = self.nodos_registros.get_index_of(&msg.nodo_registro);
        if let Some(index) = registro {
            self.nodos_registros.do_send_to(
                index,
                &RestaurarEstado {
                    restaurantes: self.restaurantes.clone().into_iter().collect(),
                },
            );
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RestaurarEstado {
    pub restaurantes: Vec<(String, (i32, i32))>,
}
impl Handler<RestaurarEstado> for RegistroRestaurantes {
    type Result = ();
    fn handle(&mut self, msg: RestaurarEstado, _ctx: &mut Context<Self>) {
        let n_registros = self.restaurantes.len();
        for (restaurante, ubicacion) in msg.restaurantes {
            self.restaurantes.entry(restaurante).or_insert(ubicacion);
        }
        if self.restaurantes.len() > n_registros {
            println!(
                "[RegistroRestaurantes] Se restauro el registro de restaurantes a: {:?}",
                self.restaurantes
            );
        } else {
            println!("[RegistroRestaurantes] No hay registros de restaurantes para recuperar.");
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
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
        self.nodos_registros.do_send_all(&Registrar {
            restaurante: msg.restaurante.clone(),
            ubicacion: msg.ubicacion,
        });
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct Eliminar {
    pub restaurante: String,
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

        self.nodos_registros.do_send_all(&Eliminar {
            restaurante: msg.restaurante.clone(),
        });
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RestaurantesCercanosA {
    pub comensal: String,
    pub ubicacion: (i32, i32),
}
impl Handler<RestaurantesCercanosA> for RegistroRestaurantes {
    type Result = ();

    fn handle(&mut self, msg: RestaurantesCercanosA, _ctx: &mut Context<Self>) {
        println!(
            "[RegistroRestaurantes] El comensal: {} quiere conocer sus restaurantes mas cercanos",
            msg.comensal
        );
        let restaurantes_cercanos: Vec<String> = self.restaurantes.keys().cloned().collect();

        self.comensal.do_send_to(
            &msg.comensal,
            &InformarRestaurantesCercanosA {
                restaurantes_cercanos,
            },
        );
    }
}
