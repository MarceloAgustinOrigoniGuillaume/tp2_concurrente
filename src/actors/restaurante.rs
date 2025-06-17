use crate::actors::comensal::InformarPedidosDisponibles;
use crate::actors::comensal::Notificar;
use crate::actors::gateway_de_pago::Commit;
use crate::actors::gateway_de_pago::Deny;
use crate::actors::gateway_de_pago::SolicitarPago;
use crate::actors::nodo_backup::Eliminar;
use crate::actors::nodo_backup::Guardar;
use crate::actors::nodo_backup::RestaurarOInicializarEstado;
use crate::actors::registro_restaurantes::Registrar;
use crate::common::estado_del_pedido::EstadoDelPedido::*;
use crate::common::estado_del_pedido::*;
use crate::common::signal_messages::StartActor;
use crate::common::signal_messages::StopActor;
use crate::repartidor::messages::{DispatchOrder, Order};
use crate::wrappers::cluster_sender::ClusterSender;
use actix::ActorContext;
use actix::ActorFutureExt;
use actix::AsyncContext;
use actix::ResponseActFuture;
use actix::WrapFuture;
use actix::{Actor, Context, Handler, Message};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::time::Duration;
use tokio::time::sleep;

#[cfg(not(feature = "test-utils"))]
pub const DELAY_ATENDIENDO_PEDIDO: u64 = 2;

#[cfg(feature = "test-utils")]
pub const DELAY_ATENDIENDO_PEDIDO: u64 = 0;

#[cfg(not(feature = "test-utils"))]
pub const DELAY_COCINANDO_PEDIDO: u64 = 4;

#[cfg(feature = "test-utils")]
pub const DELAY_COCINANDO_PEDIDO: u64 = 0;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PedidoTomado {
    pub id: i32,
    pub comensal: String,
    pub ubicacion_comensal: (i32, i32),
    pub estado: EstadoDelPedido,
    pub timestamp: u64,
}

impl PedidoTomado {
    pub fn new(
        comensal: String,
        id: i32,
        ubicacion_comensal: (i32, i32),
        estado: EstadoDelPedido,
    ) -> Self {
        Self {
            comensal,
            id,
            ubicacion_comensal,
            estado,
            timestamp: rand::thread_rng().r#gen(),
        }
    }
}

/// Representa una instancia de un restaurante dentro del sistema
///
/// Cada restaurante mantiene una cola de pedidos a procesar, maneja el estado
/// de cada uno, coordina con otros actores del sistema para guardar el estado de
/// cada pedido, solicitar pagos, etc
///

pub struct Restaurante {
    /// Dirección del restaurante
    address: String,

    /// Ubicacion del restaurante
    ubicacion: (i32, i32),

    /// Menu del restaurante, representado por identificadores de platos
    menu: Vec<i32>,

    /// Cola de pedidos pendientes a procesar
    pedidos: Vec<PedidoTomado>,

    /// Pedidos que estan actualmente en proceso
    pedidos_en_proceso: HashMap<String, PedidoTomado>,

    /// Canal para registrar el restaurante en el sistema
    sender_registros_restaurantes: ClusterSender,

    /// Canal para guardar estados de los pedidos
    sender_backups: ClusterSender,

    /// Canal para comunicarse con el delivery
    sender_coordinators_delivery: ClusterSender,

    /// Canal para enviar mensajes a comensales
    sender_by_ip: ClusterSender,

    /// Canal para comunicarse con el gateway de pagos
    gateway: ClusterSender,

    /// Probabilidad que simula disponibilidad de stock de un pedido
    probabilidad_exito_stock: f64,
}
impl Restaurante {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        address: String,
        ubicacion: (i32, i32),
        menu: Vec<i32>,
        sender_registros_restaurantes: ClusterSender,
        sender_backups: ClusterSender,
        sender_coordinators_delivery: ClusterSender,
        gateway: ClusterSender,
        sender_by_ip: ClusterSender,
        probabilidad_exito_stock: f64,
    ) -> Self {
        Self {
            address,
            ubicacion,
            menu,
            sender_registros_restaurantes,
            sender_backups,
            sender_coordinators_delivery,
            sender_by_ip,
            pedidos: Vec::new(),
            pedidos_en_proceso: HashMap::new(),
            gateway,
            probabilidad_exito_stock,
        }
    }

    pub fn manejar_pedido(&mut self, pedido: PedidoTomado, ctx: &mut Context<Self>) {
        match pedido.estado {
            EstadoDelPedido::Tomado => self.manejar_pedido_tomado(pedido),
            EstadoDelPedido::EnPreparacion => self.manejar_pedido_en_preparacion(pedido, ctx),
            EstadoDelPedido::Listo => self.manejar_pedido_listo(pedido),
            EstadoDelPedido::EnCamino => {}
            EstadoDelPedido::Entregado => {}
            EstadoDelPedido::Cancelado => self.manejar_pedido_cancelado(pedido),
            EstadoDelPedido::Pagando => self.manejar_pedido_pagando(pedido),
            EstadoDelPedido::PagoAceptado => self.manejar_pedido_pago_aceptado(pedido),
            EstadoDelPedido::PagoRechazado => self.manejar_pedido_pago_rechazado(pedido),
        };
    }

    pub fn guardar_pedido_en_nodo_backup(&self, pedido: PedidoTomado) {
        let mensaje = Guardar {
            restaurante: self.address.clone(),
            comensal: pedido.comensal.clone(),
            monto: pedido.id,
            ubicacion: pedido.ubicacion_comensal,
            estado: pedido.estado.clone(),
        };

        self.sender_backups.do_send_any(mensaje);
    }

    pub fn actualizar_pedido(&mut self, mut pedido: PedidoTomado, estado: EstadoDelPedido) {
        pedido.estado = estado;
        self.pedidos.push(pedido);
    }

    pub fn manejar_pedido_tomado(&mut self, pedido: PedidoTomado) {
        println!("[Restaurante] Pedido comensal -{}- tomado", pedido.comensal);
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.pedidos_en_proceso
            .insert(pedido.comensal.clone(), pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: Tomado,
            },
        );

        self.actualizar_pedido(pedido, EstadoDelPedido::Pagando);
    }

    pub fn manejar_pedido_en_preparacion(&mut self, pedido: PedidoTomado, ctx: &mut Context<Self>) {
        println!(
            "[Restaurante] Pedido comensal -{}- en preparacion",
            pedido.comensal
        );

        if self.stock_suficiente() {
            self.guardar_pedido_en_nodo_backup(pedido.clone());
            self.sender_by_ip.do_send_to(
                &pedido.comensal,
                &Notificar {
                    nuevo_estado_del_pedido: EnPreparacion,
                },
            );
            ctx.address()
                .try_send(CocinarPedido {
                    pedido: pedido.clone(),
                })
                .unwrap();
        } else {
            self.actualizar_pedido(pedido.clone(), EstadoDelPedido::Cancelado);

            self.gateway.do_send_any(Deny {
                restaurante: self.address.clone(),
                comensal: pedido.comensal,
                timestamp: pedido.timestamp,
            });
        }
    }

    pub fn manejar_pedido_listo(&mut self, pedido: PedidoTomado) {
        println!("[Restaurante] Pedido comensal -{}- listo", pedido.comensal);
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: Listo,
            },
        );
        self.sender_coordinators_delivery
            .do_send_any(DispatchOrder::new(Order::new(
                &pedido.comensal,
                pedido.ubicacion_comensal,
                self.ubicacion,
            )));
        self.sender_backups.do_send_any(Eliminar {
            restaurante: self.address.clone(),
            comensal: pedido.comensal,
        });
    }

    pub fn stock_suficiente(&self) -> bool {
        let mut rng = rand::thread_rng();
        rng.gen_bool(self.probabilidad_exito_stock.into())
    }

    pub fn manejar_pedido_pagando(&mut self, pedido: PedidoTomado) {
        println!(
            "[Restaurante] Pedido comensal -{}- pagando",
            pedido.comensal
        );
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: Pagando,
            },
        );

        self.pedidos_en_proceso
            .insert(pedido.comensal.clone(), pedido.clone());
        self.gateway.do_send_any(SolicitarPago {
            restaurante: self.address.clone(),
            comensal: pedido.comensal,
            timestamp: pedido.timestamp,
        });
    }

    pub fn manejar_pedido_cancelado(&self, pedido: PedidoTomado) {
        println!(
            "[Restaurante] Pedido comensal -{}- cancelado",
            pedido.comensal
        );
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: Cancelado,
            },
        );
        self.sender_backups.do_send_any(Eliminar {
            restaurante: self.address.clone(),
            comensal: pedido.comensal,
        });
    }

    pub fn manejar_pedido_pago_aceptado(&mut self, pedido: PedidoTomado) {
        println!(
            "[Restaurante] Pedido comensal -{}- pagado exitosamente",
            pedido.comensal
        );
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: PagoAceptado,
            },
        );
        self.actualizar_pedido(pedido, EstadoDelPedido::EnPreparacion);
    }

    pub fn manejar_pedido_pago_rechazado(&self, pedido: PedidoTomado) {
        println!(
            "[Restaurante] Pedido comensal -{}- rechazado",
            pedido.comensal
        );
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: PagoRechazado,
            },
        );
        self.sender_backups.do_send_any(Eliminar {
            restaurante: self.address.clone(),
            comensal: pedido.comensal,
        });
    }
}
impl Actor for Restaurante {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Restaurante] Registrando");
    }
}

#[derive(Serialize, Deserialize)]
pub struct RestaurarEstado {
    pub pedidos: Vec<PedidoTomado>,
}

impl Message for RestaurarEstado {
    type Result = ();
}
impl Handler<RestaurarEstado> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: RestaurarEstado, ctx: &mut Context<Self>) {
        if !msg.pedidos.is_empty() {
            println!("[Restaurante] Restaurando estado anterior");
            for pedido in msg.pedidos {
                self.pedidos.push(pedido)
            }
            ctx.address().try_send(ProcesarPedido {}).unwrap();
        } else {
            println!("[Restaurante] No hay estado para restaurar");
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct PedidosDisponibles {
    pub addr_comensal: String,
}
impl Message for PedidosDisponibles {
    type Result = ();
}
impl Handler<PedidosDisponibles> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: PedidosDisponibles, _ctx: &mut Context<Self>) {
        println!("[Restaurante] Informando pedidos disponibles");
        self.sender_by_ip.do_send_to(
            &msg.addr_comensal,
            &InformarPedidosDisponibles {
                menu: self.menu.clone(),
            },
        )
    }
}

#[derive(Serialize, Deserialize)]
pub struct ProcesarPedido {}
impl Message for ProcesarPedido {
    type Result = ();
}
impl Handler<ProcesarPedido> for Restaurante {
    type Result = ();
    fn handle(&mut self, _msg: ProcesarPedido, ctx: &mut Context<Self>) {
        while let Some(pedido) = self.pedidos.pop() {
            self.manejar_pedido(pedido, ctx);
        }
        if !self.pedidos.is_empty() {
            ctx.address().try_send(ProcesarPedido {}).unwrap();
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct CocinarPedido {
    pedido: PedidoTomado,
}

impl Message for CocinarPedido {
    type Result = ();
}

impl Handler<CocinarPedido> for Restaurante {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: CocinarPedido, _ctx: &mut Context<Self>) -> Self::Result {
        let pedido = msg.pedido.clone();

        Box::pin(
            async move {
                sleep(Duration::from_secs(DELAY_COCINANDO_PEDIDO)).await;
                pedido
            }
            .into_actor(self)
            .map(|pedido, actor, ctx| {
                actor.actualizar_pedido(pedido, EstadoDelPedido::Listo);
                ctx.address().do_send(ProcesarPedido {});
            }),
        )
    }
}

#[derive(Serialize, Deserialize)]
pub struct NuevoPedido {
    pub comensal: String,
    pub monto: i32,
    pub ubicacion_comensal: (i32, i32),
}
impl Message for NuevoPedido {
    type Result = ();
}
impl Handler<NuevoPedido> for Restaurante {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: NuevoPedido, ctx: &mut Context<Self>) -> Self::Result {
        let pedido = PedidoTomado::new(
            msg.comensal.clone(),
            msg.monto,
            msg.ubicacion_comensal,
            Tomado,
        );

        println!(
            "[Restaurante] Tomando pedido de comensal {}",
            pedido.comensal
        );
        self.pedidos.push(pedido.clone());

        let addr = ctx.address();
        let debe_procesar = self.pedidos.len() == 1;

        Box::pin(
            async move {
                sleep(Duration::from_secs(DELAY_ATENDIENDO_PEDIDO)).await;
                (debe_procesar, addr)
            }
            .into_actor(self)
            .map(|(debe_procesar, addr), _actor, _ctx| {
                if debe_procesar {
                    let _ = addr.try_send(ProcesarPedido {});
                }
            }),
        )
    }
}

#[derive(Serialize, Deserialize)]
pub struct AceptarPago {
    pub comensal: String,
}
impl Message for AceptarPago {
    type Result = ();
}
impl Handler<AceptarPago> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: AceptarPago, ctx: &mut Context<Self>) {
        if let Some(pedido) = self.pedidos_en_proceso.remove(&msg.comensal) {
            println!(
                "[Restaurante] El pago del comensal {} fue aceptado",
                msg.comensal
            );

            let mensaje = Guardar {
                restaurante: self.address.clone(),
                comensal: msg.comensal,
                monto: pedido.id,
                ubicacion: pedido.ubicacion_comensal,
                estado: EstadoDelPedido::PagoAceptado,
            };

            self.sender_backups.do_send_any(mensaje);
            self.actualizar_pedido(pedido.clone(), EstadoDelPedido::PagoAceptado);
            self.gateway.do_send_any(Commit {
                restaurante: self.address.clone(),
                comensal: pedido.comensal,
                timestamp: pedido.timestamp,
            });
            ctx.address().try_send(ProcesarPedido {}).unwrap();
        } else {
            println!(
                "[Restaurante] No se encontro el pedido para el comensal: {}",
                msg.comensal
            );
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct RechazarPago {
    pub comensal: String,
}
impl Message for RechazarPago {
    type Result = ();
}
impl Handler<RechazarPago> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: RechazarPago, ctx: &mut Context<Self>) {
        if let Some(pedido) = self.pedidos_en_proceso.remove(&msg.comensal) {
            println!(
                "[Restaurante] El pago del comensal {} fue rechazado",
                msg.comensal
            );

            let mensaje = Guardar {
                restaurante: self.address.clone(),
                comensal: msg.comensal,
                monto: pedido.id,
                ubicacion: pedido.ubicacion_comensal,
                estado: EstadoDelPedido::PagoRechazado,
            };

            self.sender_backups.do_send_any(mensaje);
            self.actualizar_pedido(pedido, EstadoDelPedido::PagoRechazado);
            ctx.address().try_send(ProcesarPedido {}).unwrap();
        } else {
            println!(
                "[Restaurante] No se encontro el pedido para el comensal: {}",
                msg.comensal
            );
        }
    }
}

impl Handler<StartActor> for Restaurante {
    type Result = ();

    fn handle(&mut self, msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Restaurante] Iniciando actor");

        self.sender_registros_restaurantes.do_send_any(Registrar {
            restaurante: self.address.clone(),
            ubicacion: self.ubicacion,
        });

        self.sender_backups
            .do_send_any(RestaurarOInicializarEstado {
                restaurante: self.address.clone(),
            });

        if msg.testing {
            println!("[Restaurante] Modo test");
        }
    }
}

impl Handler<StopActor> for Restaurante {
    type Result = ();

    fn handle(&mut self, _msg: StopActor, ctx: &mut Context<Self>) -> Self::Result {
        println!("[Restaurante] Detenido");

        ctx.stop();
    }
}
