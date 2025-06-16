use actix::prelude::*;

use crate::repartidor::coordinator::DeliveryCoordinator;
use crate::repartidor::messages::*;
use crate::repartidor::sync_messages::*;

use crate::actors::comensal::Notificar;
use crate::common::estado_del_pedido::EstadoDelPedido::EnCamino;

impl Handler<AskCurrentOrders> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: AskCurrentOrders, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!(
                "[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery"
            );
            return;
        }

        println!(
            "[Coordinator Delivery] Received Req current orders from {} , location {:?}",
            msg.address, msg.location
        );

        self.manager.do_send_to_external(
            &msg.address,
            &ListActiveOrders::new(self.pending_orders.values().cloned().collect()),
        );
    }
}
impl Handler<RegisterDelivery> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: RegisterDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!(
                "[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery"
            );
            return;
        }

        println!(
            "[Coordinator Delivery] Received Register/Request orders from {} , location {:?}",
            msg.address, msg.location
        );

        match self.new_register(&msg.address) {
            Some(state) => {
                println!("[Coordinator Delivery] Existed Delivery state: {:?}", state);
                self.manager
                    .do_send_to_external(&msg.address, &PreviousDeliveryState::new(state.clone()));
            }
            None => {
                println!(
                    "[Coordinator Delivery] New Delivery registered! {}",
                    msg.address
                );

                // Forward/gossip new delivery
                self.manager
                    .do_send_all(&ForwardNewDelivery::new(msg.address.clone()));

                // Notify no previous state
                self.manager.do_send_to_external(
                    &msg.address,
                    &PreviousDeliveryState::new(DeliveryState::new(None)),
                );
            }
        };
    }
}

impl Handler<DispatchOrder> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: DispatchOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!(
                "[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery"
            );
            return;
        }

        println!(
            "[Coordinator Delivery] Received Dispatch order,i.e new order ... {:?} ",
            msg.order
        );

        self.add_pending(&msg.order);
        println!("GOT {} Pending orders!", self.pending_orders.len());

        self.manager
            .do_send_all(&ForwardNewOrder::new(msg.order.clone()));
        self.notify_deliveries_new_order(&msg.order);
    }
}

impl Handler<TakeOrder> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: TakeOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!(
                "[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery"
            );
            return;
        }

        if !self.manager.is_leader() {
            println!(
                "[Coordinator Delivery] Received Take Order but not the leader! forward Take order to the leader"
            );

            // Forward/gossip order take to leader. And the leader does the work!
            self.manager
                .do_send_leader(&ForwardTakeOrder::new(&msg.delivery_adr, &msg.order));

            return;
        }
        println!(
            "[Coordinator Delivery] Received Taker order,i.e from ... {} take {:?}",
            msg.delivery_adr, msg.order
        );

        if self.handle_take_order(&msg.delivery_adr, &msg.order) {
            // Notify taken order to the rest!
            self.sender_comensals.do_send_to(
                &msg.order.client_adr,
                &Notificar {
                    nuevo_estado_del_pedido: EnCamino,
                },
            );

            self.manager
                .do_send_all(&NotifyTakenOrder::new(&msg.delivery_adr, &msg.order));
        }

    }
}

impl Handler<NotifyFinishOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: NotifyFinishOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!(
                "[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery"
            );
            return;
        }

        if self.finish_order(&msg.delivery_addr, &msg.order) {
            println!(
                "[Coordinator Delivery] Received Finished order delivery: {} finished: {:?}",
                msg.delivery_addr, msg.order
            );

            self.manager
                .do_send_all(&ForwardFinishedOrder::new(&msg.delivery_addr, &msg.order));
        } else {
            println!(
                "[Coordinator Delivery] Invalid Notify Finish order delivery: {} finished: {:?}",
                msg.delivery_addr, msg.order
            );
        }

        self.manager.do_send_to_external(
            &msg.delivery_addr,
            &ListActiveOrders::new(self.pending_orders.values().cloned().collect()),
        );
    }
}
