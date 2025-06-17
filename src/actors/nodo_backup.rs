use actix::prelude::*;

use crate::wrappers::cluster_sender::ClusterSender;

use crate::common::distributed_manager::DistributedManager;
use crate::common::distributed_messages::*;

use crate::actors::comensal::Notificar as NotificarComensal;
use crate::actors::registro_restaurantes::Eliminar as EliminarRestaurante;
use crate::actors::restaurante::PedidoTomado;
use crate::actors::restaurante::RestaurarEstado as RestaurarEstadoRestaurante;
use crate::common::estado_del_pedido::EstadoDelPedido;
use serde::{Deserialize, Serialize};

use crate::common::signal_messages::*;

use std::collections::HashMap;

pub const TIMEOUT_BEFORE_STARTING_ELECTION: u64 = 600;

pub const TIMEOUT_BEFORE_STARTING_ELECTION_TESTING: u64 = 100;

pub const ASSUME_DEAD: i32 = 4;

#[cfg(not(feature = "test-utils"))]
pub const DELAY_FOR_LEADER_HEARTBEAT: u64 = 1000;

#[cfg(feature = "test-utils")]
pub const DELAY_FOR_LEADER_HEARTBEAT: u64 = 90;

#[cfg(not(feature = "test-utils"))]
pub const TIMEOUT_FOR_LEADER_HEARTBEAT: u64 = 1500;

#[cfg(feature = "test-utils")]
pub const TIMEOUT_FOR_LEADER_HEARTBEAT: u64 = 100;

#[cfg(not(feature = "test-utils"))]
pub const DELAY_BEFORE_CLEAN_RESTAURANTS: u64 = 1500;

#[cfg(feature = "test-utils")]
pub const DELAY_BEFORE_CLEAN_RESTAURANTS: u64 = 100;

/// Modelo de actor para la aplicación de respaldo (backup).
///
/// Mantener una copia del estado de los pedidos de los Restaurantes.
/// Asegurar que los pedidos tomados sean preparados dentro de un
/// tiempo establecido o notificar al cliente en caso contrario.
pub struct NodoBackup {
    manager: DistributedManager,
    nodos_registro_restaurantes: ClusterSender,
    backup: HashMap<String, Vec<PedidoTomado>>, // (String, i32, (i32, i32), EstadoDelPedido)
    should_do_initial_selection: bool,
    estado_restaurantes: HashMap<String, i32>,
}

impl NodoBackup {
    pub fn new(manager: DistributedManager, registro_restaurantes: ClusterSender) -> Self {
        NodoBackup {
            nodos_registro_restaurantes: registro_restaurantes,
            manager,
            backup: HashMap::new(),
            should_do_initial_selection: true,
            estado_restaurantes: HashMap::new(),
        }
    }
}

impl Actor for NodoBackup {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        // Eleccion de lider
        println!("[NodoBackup] Iniciado, esperando heartbeat o elección de líder...");
    }
    fn stopped(&mut self, _ctx: &mut Self::Context) {
        self.manager.notify_stop();
    }
}

impl Handler<StopActor> for NodoBackup {
    type Result = ();
    fn handle(&mut self, _msg: StopActor, _ctx: &mut Context<Self>) -> Self::Result {
        _ctx.stop();
    }
}

impl Handler<StartActor> for NodoBackup {
    type Result = ResponseActFuture<Self, ()>;
    fn handle(&mut self, _msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        let _name = self.manager.address.clone();
        // Initial wait to give some time to receive a heartbeat from a current leader If it exists.
        let testing = _msg.testing;

        Box::pin(
            async move {
                // Espera inicial para recibir heartbeat de un líder existente
                if !testing {
                    tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_FOR_LEADER_HEARTBEAT)).await;
                }
            }
            .into_actor(self)
            .map(|_, this, _| {
                // Si no se recibe un heartbeat, se asume que no hay líder y se inicia una elección.
                if  this.should_do_initial_selection {
                    println!("[NodoBackup] No hubo heartbeat del lider, timeout de {} antes de iniciar una eleccion ms", TIMEOUT_BEFORE_STARTING_ELECTION);
                    this.manager.do_send_all(&RegistrarNodoBackup::new(this.manager.address.clone()));
                    return true;
                }
                false
            }).then(move |should_wait, this, _ctx|{
                 async  move{
                    if should_wait {
                        if testing {
                            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_BEFORE_STARTING_ELECTION_TESTING)).await;
                        } else{

                            tokio::time::sleep(std::time::Duration::from_millis(TIMEOUT_BEFORE_STARTING_ELECTION)).await;
                        }
                    }
                }.into_actor(this)
            }).map(|_, this, _ctx| {
                if this.should_do_initial_selection {
                    println!("[NodoBackup] Asumimos que aun no hay lider, comienza la eleccion");
                    this.should_do_initial_selection = false;
                    _ctx.address().do_send(RestartLeaderElectionBackup::new());
                }
            })
        )
    }
}

// MENSAJES:

/// Solicita a NodoBackup que restaure o inicialice el estado de un restaurante.
///
/// Si el restaurante no tiene estado previo, se inicializa en el backup y se propaga la inicialización.
/// Luego, NodoBackup envía el estado actual de los pedidos al actor Restaurante correspondiente.
#[derive(Serialize, Deserialize)]
pub struct RestaurarOInicializarEstado {
    pub restaurante: String,
}
impl Message for RestaurarOInicializarEstado {
    type Result = ();
}
impl Handler<RestaurarOInicializarEstado> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: RestaurarOInicializarEstado, _ctx: &mut Context<Self>) {
        // Inicializar backup y estado_restaurantes si no existen
        let estado_restaurante = self.backup.entry(msg.restaurante.clone()).or_default();

        self.estado_restaurantes
            .entry(msg.restaurante.clone())
            .or_insert(0);

        println!(
            "[NodoBackup] Estado restaurado/inicializado para restaurante '{}': {:?}",
            msg.restaurante, estado_restaurante
        );

        // Propagar inicialización a los demás nodos backup si era nuevo
        if estado_restaurante.is_empty() {
            let replica = InicializarRestauranteBackup {
                restaurante: msg.restaurante.clone(),
            };
            self.manager.do_send_all(&replica);
        }

        // Enviar el estado al restaurante
        let restaurar_estado_msg = RestaurarEstadoRestaurante {
            pedidos: estado_restaurante.clone(),
        };

        self.manager
            .do_send_to_external(&msg.restaurante, &restaurar_estado_msg);
    }
}

/// Solicita a NodoBackup que guarde un nuevo pedido para un restaurante.
///
/// El pedido se almacena en el backup y se replica a los demás nodos backup.
/// Además, se reinicia el contador de actividad del restaurante.
#[derive(Serialize, Deserialize)]
pub struct Guardar {
    pub restaurante: String,
    pub comensal: String,
    pub monto: i32,
    pub ubicacion: (i32, i32),
    pub estado: EstadoDelPedido,
}
impl Message for Guardar {
    type Result = ();
}
impl Handler<Guardar> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: Guardar, _ctx: &mut Context<Self>) {
        println!(
            "[NodoBackup] Guardado el pedido de {:?} por monto {} en ubicación {:?}",
            msg.comensal, msg.monto, msg.ubicacion
        );
        let pedido = self.backup.entry(msg.restaurante.clone()).or_default();
        pedido.push(PedidoTomado::new(
            msg.comensal.clone(),
            msg.monto,
            msg.ubicacion,
            msg.estado.clone(),
        ));
        // Replicar a otros nodos backup
        let replica = ReplicarPedido {
            restaurante: msg.restaurante.clone(),
            comensal: msg.comensal,
            monto: msg.monto,
            ubicacion: msg.ubicacion,
            estado: msg.estado,
        };
        self.manager.do_send_all(&replica);

        // Resetear el estado del restaurante
        self.estado_restaurantes.insert(msg.restaurante, 0);
    }
}

/// Solicita a NodoBackup que elimine uno o todos los pedidos de un restaurante.
///
/// Si `comensal` es una cadena vacía, se eliminan todos los pedidos del restaurante.
/// Si `comensal` tiene valor, se elimina solo el pedido correspondiente a ese comensal.
/// La eliminación se replica a los demás nodos backup.
#[derive(Serialize, Deserialize)]
pub struct Eliminar {
    pub restaurante: String,
    pub comensal: String,
}
impl Message for Eliminar {
    type Result = ();
}
impl Handler<Eliminar> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: Eliminar, _ctx: &mut Context<Self>) {
        if !(self.backup.contains_key(&msg.restaurante)) {
            println!(
                "[NodoBackup] No se encontró el restaurante: {}",
                msg.restaurante
            );
            return;
        }

        if msg.comensal.is_empty() {
            // Eliminar todos los pedidos del restaurante
            self.backup.remove(&msg.restaurante);
            println!(
                "[NodoBackup] Todos los pedidos del restaurante {} eliminados.",
                msg.restaurante
            );
            return;
        } else if let Some(pedidos) = self.backup.get_mut(&msg.restaurante) {
            // Eliminar un pedido específico del comensal
            let tamanio_antes_de_eliminar = pedidos.len();
            pedidos.retain(|pedido| pedido.comensal != msg.comensal);
            if pedidos.len() < tamanio_antes_de_eliminar {
                println!(
                    "[NodoBackup] Pedido de {} eliminado del restaurante {}.",
                    msg.comensal, msg.restaurante
                );
            } else {
                println!(
                    "[NodoBackup] No se encontró el pedido de {} en el restaurante {}.",
                    msg.comensal, msg.restaurante
                );
            }
        }
        // Replicar a otros nodos backup
        let replica = ReplicarEliminacionDePedido {
            restaurante: msg.restaurante,
            comensal: msg.comensal,
        };
        self.manager.do_send_all(&replica);
    }
}

// MENSAJES PARA REPLICACION DE ESTADO:

#[derive(Message, Serialize, Deserialize, Clone)]
#[rtype(result = "()")]
pub struct ReplicarPedido {
    pub restaurante: String,
    pub comensal: String,
    pub monto: i32,
    pub ubicacion: (i32, i32),
    pub estado: EstadoDelPedido,
}

#[derive(Message, Serialize, Deserialize, Clone)]
#[rtype(result = "()")]
pub struct ReplicarEliminacionDePedido {
    pub restaurante: String,
    pub comensal: String,
}

#[derive(Message, Serialize, Deserialize, Clone)]
#[rtype(result = "()")]
pub struct InicializarRestauranteBackup {
    pub restaurante: String,
}

impl Handler<ReplicarPedido> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: ReplicarPedido, _ctx: &mut Context<Self>) {
        let pedido = self.backup.entry(msg.restaurante.clone()).or_default();
        if !pedido.iter().any(|pedido| pedido.comensal == msg.comensal) {
            let comensal = msg.comensal.clone();
            pedido.push(PedidoTomado::new(
                msg.comensal,
                msg.monto,
                msg.ubicacion,
                msg.estado,
            ));
            println!(
                "[NodoBackup] [Replica] Guardado el pedido de {} en {}",
                comensal, msg.restaurante
            );
        }
    }
}

impl Handler<ReplicarEliminacionDePedido> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: ReplicarEliminacionDePedido, _ctx: &mut Context<Self>) {
        if let Some(pedidos) = self.backup.get_mut(&msg.restaurante) {
            let antes = pedidos.len();
            pedidos.retain(|pedido| pedido.comensal != msg.comensal);
            if pedidos.len() < antes {
                println!(
                    "[NodoBackup] [Replica] Pedido de {} eliminado en {}",
                    msg.comensal, msg.restaurante
                );
            }
        }
    }
}

impl Handler<InicializarRestauranteBackup> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: InicializarRestauranteBackup, _ctx: &mut Context<Self>) {
        if !self.backup.contains_key(&msg.restaurante) {
            self.backup.insert(msg.restaurante.clone(), Vec::new());
            println!(
                "[NodoBackup] [Replica] Restaurante '{}' inicializado por propagación.",
                msg.restaurante
            );
        }
    }
}

// MENSAJES PARA LOGICA DISTRIBUIDA:

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RestartLeaderElectionBackup;
impl Default for RestartLeaderElectionBackup {
    fn default() -> Self {
        Self::new()
    }
}

impl RestartLeaderElectionBackup {
    pub fn new() -> Self {
        Self {}
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct NotifyAliveBackup;
impl Default for NotifyAliveBackup {
    fn default() -> Self {
        Self::new()
    }
}

impl NotifyAliveBackup {
    pub fn new() -> Self {
        Self {}
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct VerifyLeaderIsAliveBackup;
impl Default for VerifyLeaderIsAliveBackup {
    fn default() -> Self {
        Self::new()
    }
}

impl VerifyLeaderIsAliveBackup {
    pub fn new() -> Self {
        Self {}
    }
}

#[derive(Message, Serialize, Deserialize, Clone)]
#[rtype(result = "()")]
pub struct RecibirEstadoBackup {
    pub leader: Option<String>,
    pub backup: HashMap<String, Vec<PedidoTomado>>,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RegistrarNodoBackup {
    pub address: String,
}
impl RegistrarNodoBackup {
    pub fn new(address: String) -> Self {
        RegistrarNodoBackup { address }
    }
}

impl Handler<RegistrarNodoBackup> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: RegistrarNodoBackup, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.registered_node(&msg.address);

        if !self.manager.is_leader() {
            return;
        }

        println!(
            "[NodoBackup] Recibido RegistrarNodoBackup de {}",
            msg.address
        );

        // Envía el estado actual al nodo que se está uniendo
        let join_state = RecibirEstadoBackup {
            leader: self.manager.leader_str(),
            backup: self.backup.clone(),
        };

        self.manager.do_send_to_internal(&msg.address, &join_state);
    }
}

impl Handler<RecibirEstadoBackup> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: RecibirEstadoBackup, _ctx: &mut Context<Self>) -> Self::Result {
        self.backup = msg.backup;
        // Actualiza el líder y el flag de inicialización
        if let Some(leader) = msg.leader {
            self.should_do_initial_selection = false;
            if self.manager.handle_new_leader(leader.clone()) {
                _ctx.address().do_send(VerifyLeaderIsAliveBackup::new());
            }
        }
        println!("[NodoBackup] Estado sincronizado desde el líder backup.");
    }
}

impl Handler<ElectionMessage> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: ElectionMessage, _ctx: &mut Context<Self>) {
        println!("[NodoBackup] RECIBIENDO ELECCION");
        self.manager.handle_election(&msg);
    }
}

impl Handler<AckMessage> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: AckMessage, _ctx: &mut Context<Self>) {
        self.manager.handle_ack(&msg);
    }
}

impl Handler<NewLeaderMessage> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: NewLeaderMessage, ctx: &mut Context<Self>) {
        if self.manager.handle_new_leader(msg.address.clone()) {
            ctx.address().do_send(VerifyLeaderIsAliveBackup::new());
        }
    }
}

impl Handler<LeaderHearbeat> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: LeaderHearbeat, _ctx: &mut Context<Self>) {
        if self.manager.has_leader() {
            self.manager.handle_heartbeat(&msg);
        } else if self.should_do_initial_selection {
            self.should_do_initial_selection = false;
            // Si el nodo backup está recuperándose, puede anunciarse
            self.manager
                .do_send_all(&RegistrarNodoBackup::new(self.manager.address.clone()));
        }
    }
}

impl Handler<RestartLeaderElectionBackup> for NodoBackup {
    type Result = ResponseActFuture<Self, ()>;
    fn handle(
        &mut self,
        _msg: RestartLeaderElectionBackup,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        println!("[NodoBackup] MANDANDO ELECCION");
        self.manager.send_election();
        let fut = async move {
            tokio::time::sleep(std::time::Duration::from_millis(
                TIMEOUT_BEFORE_STARTING_ELECTION_TESTING,
            ))
            .await;
        };
        Box::pin(fut.into_actor(self).map(|_, actor, _ctx| {
            let ack = actor.manager.received_ack();

            if ack {
                return;
            }

            println!("[NodoBackup] Seteandome como lider");
            actor.manager.set_self_leader();
            _ctx.address().do_send(NotifyAliveBackup::new());
            _ctx.address().do_send(CleanDeadRestaurants::new());
        }))
    }
}

impl Handler<NotifyAliveBackup> for NodoBackup {
    type Result = ResponseActFuture<Self, ()>;
    fn handle(&mut self, _msg: NotifyAliveBackup, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_heartbeat();
        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(DELAY_FOR_LEADER_HEARTBEAT))
                    .await;
            }
            .into_actor(self)
            .map(|_, _actor, ctx| {
                ctx.address().do_send(NotifyAliveBackup::new());
            }),
        )
    }
}

impl Handler<VerifyLeaderIsAliveBackup> for NodoBackup {
    type Result = ResponseActFuture<Self, ()>;
    fn handle(
        &mut self,
        _msg: VerifyLeaderIsAliveBackup,
        _ctx: &mut Context<Self>,
    ) -> Self::Result {
        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(
                    TIMEOUT_FOR_LEADER_HEARTBEAT,
                ))
                .await;
            }
            .into_actor(self)
            .map(|_, actor, ctx| {
                if actor.manager.missed_heartbeat() > 4 {
                    actor.manager.reset_leader();
                    ctx.address().do_send(RestartLeaderElectionBackup::new());
                } else {
                    ctx.address().do_send(VerifyLeaderIsAliveBackup::new());
                }
            }),
        )
    }
}

// MENSAJES PARA MANEJAR ESTADO DE RESTAURANTES:

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct CleanDeadRestaurants;
impl Default for CleanDeadRestaurants {
    fn default() -> Self {
        Self::new()
    }
}

impl CleanDeadRestaurants {
    pub fn new() -> Self {
        CleanDeadRestaurants {}
    }
}
impl Handler<CleanDeadRestaurants> for NodoBackup {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: CleanDeadRestaurants, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Backup Node] CHECK DEAD RESTAURANTS");
        let mut restaurantes_caidos = Vec::new();
        let restaurantes: Vec<String> = self.estado_restaurantes.keys().cloned().collect();

        for restaurante in restaurantes {
            let status = self
                .estado_restaurantes
                .entry(restaurante.clone())
                .or_insert(0);
            *status += 1;

            if *status > ASSUME_DEAD {
                restaurantes_caidos.push(restaurante.clone());
            }
        }

        for restaurante in restaurantes_caidos {
            if let Some(pedidos) = self.backup.get(&restaurante) {
                for pedido in pedidos {
                    let notificar_msg = NotificarComensal {
                        nuevo_estado_del_pedido: EstadoDelPedido::Cancelado,
                    };

                    self.manager
                        .do_send_to_external(&pedido.comensal, &notificar_msg);
                }
            }

            // Notificar a nodos de registro restaurantes
            println!("[Backup Node] Cleaning up dead Restaurant {} ", restaurante);
            let eliminar_msg = EliminarRestaurante {
                restaurante: restaurante.clone(),
            };
            self.nodos_registro_restaurantes.do_send_any(eliminar_msg);

            // Eliminar del backup
            let eliminar_pedidos_msg = Eliminar {
                restaurante: restaurante.clone(),
                comensal: String::new(),
            };
            self.manager.do_send_all(&eliminar_pedidos_msg);

            // Eliminar del controlador de estados
            self.estado_restaurantes.remove(&restaurante);
        }

        // Limpieza periodica
        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(
                    DELAY_BEFORE_CLEAN_RESTAURANTS,
                ))
                .await;
            }
            .into_actor(self)
            .map(|_, _, ctx| {
                ctx.address().do_send(CleanDeadRestaurants::new());
            }),
        )
    }
}
