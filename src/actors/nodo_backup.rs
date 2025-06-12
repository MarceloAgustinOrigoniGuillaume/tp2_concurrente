use actix::prelude::*;

//use actix::{ Actor, Addr, Context, Handler, Message, WrapFuture, AsyncContext, ActorFutureExt, ResponseActFuture };

use crate::wrappers::cluster_sender::ClusterSender;

use crate::common::distributed_manager::DistributedManager;
use crate::common::distributed_messages::*;




use serde::{Serialize, Deserialize};
use std::collections::HashMap;

// ACTOR: Mantener una copia del estado de los pedidos de los Restaurantes
//        Asegurar que los pedidos tomados sean preparados dentro de un 
//        tiempo establecido o notificar al cliente en caso contrario.

//nodos_backup: Vec<Addr<NodoBackup>>,
// Vec<Addr<RegistroRestaurantes>>
//nodos_registro_restaurantes: Vec<Addr<RedirectActor>>,
// HashMap<Addr<Restaurante>, Vec<(Addr<Comensal>, monto, ubicacion), timestamp>>

pub struct NodoBackup {
    manager: DistributedManager,
    nodos_registro_restaurantes: ClusterSender,
    backup: HashMap<String, Vec<(String, i32, (i32, i32))>>,

    // Nuevo campo para manejo distribuido
    // Indica si debe hacer la elección inicial
    should_do_initial_selection: bool,
}

/*
Para mandarle a los nodos registro restaurantes fijarse en delivery.rs ... la idea es la misma
'any' es el unico metodo por ahora almenos, basicamente le envia de a uno hasta que uno le llega..

    self.nodos_registro_restaurantes.do_send_any(RestaurantDied::new(restaurant_address));
*/

impl NodoBackup {
    pub fn new(manager: DistributedManager, registro_restaurantes: ClusterSender) -> Self {
        NodoBackup {
            nodos_registro_restaurantes: registro_restaurantes,
            manager: manager,
            backup: HashMap::new(),
            should_do_initial_selection: true,
            //nodos_backup: Vec::new(),
            //nodos_registro_restaurantes: Vec::new(),
        }
    }
}

impl Actor for NodoBackup {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        println!("[NodoBackup] Iniciado, esperando heartbeat o elección de líder...");
        ctx.spawn(
            async {
                // Espera inicial para recibir heartbeat de un líder existente
                tokio::time::sleep(std::time::Duration::from_millis(1800)).await;
            }
            .into_actor(self)
            .map(|_, this, _| {
                // Si no se recibe un heartbeat, se asume que no hay líder y se inicia una elección.
                if  this.should_do_initial_selection {
                    println!("[NodoBackup] No hubo heartbeat del lider, timeout de {} antes de iniciar una eleccion ms", 600);
                    this.manager.do_send_all(&RegisterBackupNode::new(this.manager.address.clone()));
                    return true;
                }
                return false;
            }).then(|should_wait, this, _ctx|{
                async move {
                    if should_wait {
                        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                    }
                }.into_actor(this)
            }).map(|_, this, _ctx| {
                if this.should_do_initial_selection {
                    println!("[NodoBackup] Asumimos que aun no hay lider, comienza la eleccion");
                    this.should_do_initial_selection = false;
                    
                    // TODO Implementar Handler para RestartLeaderElection! Si queres toma de ref el coordinator.rs
                    //_ctx.address().do_send(RestartLeaderElection::new());
                }
            }),
        );
    }
}

// MENSAJES:

#[derive(Serialize , Deserialize)]
pub struct RestaurarOInicializarEstado {
    pub restaurante: String,
}
impl Message for RestaurarOInicializarEstado {
    type Result = ();
}
impl Handler<RestaurarOInicializarEstado> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: RestaurarOInicializarEstado, _ctx: &mut Context<Self>) {
        if let Some(pedidos) = self.backup.get(&msg.restaurante) {
            println!("[NodoBackup] Estado restaurado para restaurante '{}': {:?}", msg.restaurante, pedidos);
        } else {
            println!("[NodoBackup] No había estado previo para '{}', inicializando...", msg.restaurante);
            self.backup.insert(msg.restaurante.clone(), Vec::new());
            println!("[NodoBackup] Restaurante '{}' inicializado y almacenado en backup.", msg.restaurante);
            // Propagar inicialización a los demás nodos backup
            let replica = InicializarRestauranteBackup { restaurante: msg.restaurante };
            self.manager.do_send_all(&replica);
        }
    }
}

#[derive(Serialize , Deserialize)]
pub struct Guardar {
    pub restaurante: String, 
    pub comensal: String,
    pub monto: i32,
    pub ubicacion: (i32, i32),
}
impl Message for Guardar {
    type Result = ();
}
impl Handler<Guardar> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: Guardar, _ctx: &mut Context<Self>) {
        println!("[NodoBackup] Guardado el pedido de {:?} por monto {} en ubicación {:?}", msg.comensal, msg.monto, msg.ubicacion);
        let pedido = self.backup.entry(msg.restaurante.clone()).or_insert_with(Vec::new);
        pedido.push((msg.comensal.clone(), msg.monto, msg.ubicacion));
        // Replicar a otros nodos backup
        let replica = ReplicarPedido {
            restaurante: msg.restaurante,
            comensal: msg.comensal,
            monto: msg.monto,
            ubicacion: msg.ubicacion,
        };
        self.manager.do_send_all(&replica);
    }
}

#[derive(Serialize , Deserialize)]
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
            println!("[NodoBackup] No se encontró el restaurante: {}", msg.restaurante);
            return;
        }
        if let Some(pedidos) = self.backup.get_mut(&msg.restaurante) {
            let tamanio_antes_de_eliminar = pedidos.len();
            pedidos.retain(|(comensal, _, _)| comensal != &msg.comensal);
            if pedidos.len() < tamanio_antes_de_eliminar {
                println!("[NodoBackup] Pedido de {} eliminado del restaurante {}.", msg.comensal, msg.restaurante);
            } else {
                println!("[NodoBackup] No se encontró el pedido de {} en el restaurante {}.", msg.comensal, msg.restaurante);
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
        let pedido = self.backup.entry(msg.restaurante.clone()).or_insert_with(Vec::new);
        if !pedido.iter().any(|(c, _, _)| c == &msg.comensal) {
            let comensal = msg.comensal.clone();
            pedido.push((msg.comensal, msg.monto, msg.ubicacion));
            println!("[NodoBackup] [Replica] Guardado el pedido de {} en {}", comensal, msg.restaurante);
        }
    }
}

impl Handler<ReplicarEliminacionDePedido> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: ReplicarEliminacionDePedido, _ctx: &mut Context<Self>) {
        if let Some(pedidos) = self.backup.get_mut(&msg.restaurante) {
            let antes = pedidos.len();
            pedidos.retain(|(comensal, _, _)| comensal != &msg.comensal);
            if pedidos.len() < antes {
                println!("[NodoBackup] [Replica] Pedido de {} eliminado en {}", msg.comensal, msg.restaurante);
            }
        }
    }
}

impl Handler<InicializarRestauranteBackup> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: InicializarRestauranteBackup, _ctx: &mut Context<Self>) {
        if !self.backup.contains_key(&msg.restaurante) {
            self.backup.insert(msg.restaurante.clone(), Vec::new());
            println!("[NodoBackup] [Replica] Restaurante '{}' inicializado por propagación.", msg.restaurante);
        }
    }
}

// MENSAJES PARA LOGICA DISTRIBUIDA:

#[derive(Message)]
#[rtype(result = "()")] 
pub struct RestartLeaderElectionBackup;
impl RestartLeaderElectionBackup {
    pub fn new() -> Self { Self {} }
}

#[derive(Message)]
#[rtype(result = "()")] 
pub struct NotifyAliveBackup;
impl NotifyAliveBackup {
    pub fn new() -> Self { Self {} }
}

#[derive(Message)]
#[rtype(result = "()")] 
pub struct VerifyLeaderIsAliveBackup;
impl VerifyLeaderIsAliveBackup {
    pub fn new() -> Self { Self {} }
}

#[derive(Message, Serialize, Deserialize, Clone)]
#[rtype(result = "()")]
pub struct BackupJoinState {
    pub leader: Option<String>,
    pub backup: HashMap<String, Vec<(String, i32, (i32, i32))>>,
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct RegisterBackupNode {
    pub address: String,
}
impl RegisterBackupNode {
    pub fn new(address: String) -> Self {
        RegisterBackupNode { address }
    }
}

impl Handler<RegisterBackupNode> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: RegisterBackupNode, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.registered_node(&msg.address);
        
        if !self.manager.is_leader() {
            return;
        }

        println!("[NodoBackup] Recibido RegisterBackupNode de {}", msg.address);

        // Envía el estado actual al nodo que se está uniendo
        let join_state = BackupJoinState {
            leader: self.manager.leader_str(),
            backup: self.backup.clone(),
        };

        self.manager.do_send_to_internal(&msg.address, &join_state);
    }
}

impl Handler<BackupJoinState> for NodoBackup {
    type Result = ();

    fn handle(&mut self, msg: BackupJoinState, _ctx: &mut Context<Self>) -> Self::Result {
        self.backup = msg.backup;
        // Actualiza el líder y el flag de inicialización
        match msg.leader {
            Some(leader) => {
                self.should_do_initial_selection = false;
                if self.manager.handle_new_leader(leader.clone()) {
                    _ctx.address().do_send(VerifyLeaderIsAliveBackup::new());
                }
            },
            _ => {}
        }
        println!("[NodoBackup] Estado sincronizado desde el líder backup.");
    }
}

impl Handler<ElectionMessage> for NodoBackup {
    type Result = ();
    fn handle(&mut self, msg: ElectionMessage, _ctx: &mut Context<Self>) {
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
            self.manager.do_send_all(&RegisterBackupNode::new(self.manager.address.clone()));
        }
    }
}

impl Handler<RestartLeaderElectionBackup> for NodoBackup {
    type Result = ResponseActFuture<Self,()>;
    fn handle(&mut self, _msg: RestartLeaderElectionBackup, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_election();
        let fut = async move {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        };
        Box::pin(fut.into_actor(self).map(|_, actor, _ctx| {
            let ack = actor.manager.received_ack();
                
                if ack {
                    return;
                }

                println!("[NodoBackup] Seteandome como lider");
                actor.manager.set_self_leader();
                _ctx.address().do_send(NotifyAliveBackup::new());
                
                //TODO: IMPLEMENTAR
                //_ctx.address().do_send(CleanDeadRestaurants::new());
            }))
    }
}

impl Handler<NotifyAliveBackup> for NodoBackup {
    type Result = ResponseActFuture<Self,()>;
    fn handle(&mut self, _msg: NotifyAliveBackup, _ctx: &mut Context<Self>) -> Self::Result {
        self.manager.send_heartbeat();
        Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        }.into_actor(self).map(|_, _actor, ctx| {
            ctx.address().do_send(NotifyAliveBackup::new());
        }))
    }
}

impl Handler<VerifyLeaderIsAliveBackup> for NodoBackup {
    type Result = ResponseActFuture<Self,()>;
    fn handle(&mut self, _msg: VerifyLeaderIsAliveBackup, _ctx: &mut Context<Self>) -> Self::Result {
        Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        }.into_actor(self).map(|_, actor, ctx| {
            if actor.manager.missed_heartbeat() > 4 {
                actor.manager.reset_leader();
                ctx.address().do_send(RestartLeaderElectionBackup::new());
            } else {
                ctx.address().do_send(VerifyLeaderIsAliveBackup::new());
            }
        }))
    }
}

/*
        // OPCION 1 MALA!!
        let comensal = RedirectActor::new_string(&msg.comensal).start();
        comensal.do_send(NotifyRemoteMessage::from(
            &InformarRestaurantesCercanosA {
                restaurantes_cercanos,
            },
        ));

        // OPCION 2 MALA!!
        let mut comensal = TcpSender::new(msg.comensal.clone())
        comensal.do_send(&InformarRestaurantesCercanosA {restaurantes_cercanos,});

*/