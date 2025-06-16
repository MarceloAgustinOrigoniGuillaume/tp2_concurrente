use crate::actors::comensal::Comensal;
use crate::actors::comensal::InformarPedidosDisponibles;
use crate::actors::comensal::Notificar;
use crate::actors::nodo_backup::Eliminar;
use crate::actors::nodo_backup::Guardar;
use crate::actors::nodo_backup::RestaurarOInicializarEstado;
use crate::actors::registro_restaurantes::Registrar;
use crate::common::estado_del_pedido::EstadoDelPedido::*;
use crate::common::estado_del_pedido::*;
use crate::deserial::event::Event;
use crate::redirect::messages::AnycastMessage;
use crate::redirect::redirect_actor::RedirectActor;
use crate::repartidor::messages::{DispatchOrder, Order};
use crate::wrappers::cluster_sender::ClusterSender;
use actix::AsyncContext;
use actix::{Actor, Addr, Context, Handler, Message};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::common::pedido::Pedido;

const MESSAGE_TIMEOUT: u64 = 1000;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct PedidoTomado {
    pub id: i32,
    pub comensal: String,
    pub ubicacion_comensal: (i32, i32),
    pub estado: EstadoDelPedido,
}

impl PedidoTomado {
    pub fn new(
        comensal: String,
        id: i32,
        ubicacion_comensal: (i32, i32),
        estado: EstadoDelPedido,
    ) -> Self {
        Self {
            comensal: comensal,
            id: id,
            ubicacion_comensal: ubicacion_comensal,
            estado: estado,
        }
    }
}

pub struct Restaurante {
    address: String,
    ubicacion: (i32, i32),
    menu: Vec<i32>,
    pedidos: Vec<PedidoTomado>,
    pedidos_en_proceso: HashMap<String, PedidoTomado>,
    sender_registros_restaurantes: ClusterSender,
    sender_backups: ClusterSender,
    sender_coordinators_delivery: ClusterSender,
    sender_by_ip: ClusterSender,
}
impl Restaurante {
    pub fn new(
        address: String,
        ubicacion: (i32, i32),
        menu: Vec<i32>,
        sender_registros_restaurantes: ClusterSender,
        sender_backups: ClusterSender,
        sender_coordinators_delivery: ClusterSender,
        gateway: ClusterSender,
        sender_by_ip: ClusterSender,
    ) -> Self {
        Self {
            address,
            ubicacion,
            menu,
            sender_registros_restaurantes: sender_registros_restaurantes,
            sender_backups: sender_backups,
            sender_coordinators_delivery: sender_coordinators_delivery,
            sender_by_ip: sender_by_ip,
            pedidos: Vec::new(),
            pedidos_en_proceso: HashMap::new(),
        }
    }

    pub fn manejar_pedido(&mut self, pedido: PedidoTomado, ctx: &mut Context<Self>) {
        let res = match pedido.estado {
            EstadoDelPedido::Tomado => self.manejar_pedido_tomado(pedido),
            EstadoDelPedido::EnPreparacion => self.manejar_pedido_en_preparacion(pedido, ctx),
            EstadoDelPedido::Listo => self.manejar_pedido_listo(pedido),
            EstadoDelPedido::EnCamino => self.manejar_pedido_en_camino(pedido),
            EstadoDelPedido::Entregado => self.manejar_pedido_entregado(pedido),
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
            monto: pedido.id.clone(),
            ubicacion: pedido.ubicacion_comensal.clone(),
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
        if self.stock_suficiente() {
            self.actualizar_pedido(pedido, EstadoDelPedido::Pagando);
        } else {
            self.actualizar_pedido(pedido, EstadoDelPedido::Cancelado);
        }
    }

    pub fn manejar_pedido_en_preparacion(&mut self, pedido: PedidoTomado, ctx: &mut Context<Self>) {
        println!(
            "[Restaurante] Pedido comensal -{}- en preparacion",
            pedido.comensal
        );
        self.guardar_pedido_en_nodo_backup(pedido.clone());
        self.sender_by_ip.do_send_to(
            &pedido.comensal,
            &Notificar {
                nuevo_estado_del_pedido: EnPreparacion,
            },
        );
        ctx.address()
            .try_send(CocinarPedido {
                comensal: pedido.comensal.clone(),
            })
            .unwrap();
        self.actualizar_pedido(pedido, EstadoDelPedido::Listo);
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
                pedido.ubicacion_comensal.clone(),
                self.ubicacion,
            )));
        self.sender_backups.do_send_any(Eliminar {
            restaurante: self.address.clone(),
            comensal: pedido.comensal,
        });
    }

    // este metodo probablemente no sea utilizado
    pub fn manejar_pedido_en_camino(&self, pedido: PedidoTomado) {
        //    println!("[Restaurante] Pedido comensal -{}- en camino", pedido.comensal);
        //    self.guardar_pedido_en_nodo_backup(pedido.clone());
        //    self.sender_by_ip.do_send_to(&pedido.comensal, &Notificar{nuevo_estado_del_pedido: EnCamino});
    }

    // este metodo probablemente no sea utilizado
    pub fn manejar_pedido_entregado(&self, pedido: PedidoTomado) {
        //    println!("[Restaurante] Pedido comensal -{}- entregado", pedido.comensal);
        //    self.guardar_pedido_en_nodo_backup(pedido.clone());
        //    self.sender_by_ip.do_send_to(&pedido.comensal, &Notificar{nuevo_estado_del_pedido: Entregado});
    }

    pub fn pagado(&self, pedido: PedidoTomado) -> bool {
        true
    }

    pub fn stock_suficiente(&self) -> bool {
        true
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
        if self.pagado(pedido.clone()) {
            self.actualizar_pedido(pedido, EstadoDelPedido::PagoAceptado);
        } else {
            self.actualizar_pedido(pedido, EstadoDelPedido::PagoRechazado);
        }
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

    pub fn cocinar_pedido_concurrentemente(&self) {}
}
impl Actor for Restaurante {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Restaurante] Registrando");
        self.sender_registros_restaurantes.do_send_any(Registrar {
            restaurante: self.address.clone(),
            ubicacion: self.ubicacion,
        });
        self.sender_backups
            .do_send_any(RestaurarOInicializarEstado {
                restaurante: self.address.clone(),
            });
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
        if msg.pedidos.len() > 0 {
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
    fn handle(&mut self, msg: ProcesarPedido, ctx: &mut Context<Self>) {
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
    comensal: String,
}

impl Message for CocinarPedido {
    type Result = ();
}

impl Handler<CocinarPedido> for Restaurante {
    type Result = ();
    fn handle(&mut self, msg: CocinarPedido, _ctx: &mut Context<Self>) {
        println!(
            "[Restaurante] Cocinando medido de comensal {}",
            msg.comensal
        );
        let pedido = &self.pedidos_en_proceso[&msg.comensal];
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
    type Result = ();
    fn handle(&mut self, msg: NuevoPedido, ctx: &mut Context<Self>) {
        let pedido = PedidoTomado {
            comensal: msg.comensal.clone(),
            id: msg.monto,
            ubicacion_comensal: msg.ubicacion_comensal,
            estado: Tomado,
        };
        println!("[Restaurante] Pedido Tomado");
        self.pedidos.push(pedido.clone());
        if self.pedidos.len() == 1 {
            ctx.address().try_send(ProcesarPedido {}).unwrap();
        }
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
    fn handle(&mut self, msg: AceptarPago, _ctx: &mut Context<Self>) {
        if let Some(pedido) = self.pedidos_en_proceso.get_mut(&msg.comensal) {
            println!(
                "[Restaurante] El pago del comensal {} fue aceptado",
                msg.comensal
            );

            pedido.estado = EstadoDelPedido::PagoAceptado;

            let mensaje = Guardar {
                restaurante: self.address.clone(),
                comensal: msg.comensal,
                monto: pedido.id.clone(),
                ubicacion: pedido.ubicacion_comensal.clone(),
                estado: pedido.estado.clone(),
            };

            self.sender_backups.do_send_any(mensaje);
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
    fn handle(&mut self, msg: RechazarPago, _ctx: &mut Context<Self>) {
        if let Some(pedido) = self.pedidos_en_proceso.get_mut(&msg.comensal) {
            println!(
                "[Restaurante] El pago del comensal {} fue rechazado",
                msg.comensal
            );

            pedido.estado = EstadoDelPedido::PagoRechazado;

            let mensaje_guardar = Guardar {
                restaurante: self.address.clone(),
                comensal: msg.comensal.clone(),
                monto: pedido.id.clone(),
                ubicacion: pedido.ubicacion_comensal.clone(),
                estado: pedido.estado.clone(),
            };

            let mensaje_pago_rechazado = Notificar {
                nuevo_estado_del_pedido: PagoRechazado,
            };

            self.sender_backups.do_send_any(mensaje_guardar);
            self.sender_by_ip
                .do_send_to(&msg.comensal, &mensaje_pago_rechazado);
        } else {
            println!(
                "[Restaurante] No se encontro el pedido para el comensal: {}",
                msg.comensal
            );
        }
    }
}
