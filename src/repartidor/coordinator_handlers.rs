use actix::prelude::*;

use crate::repartidor::coordinator::{DeliveryCoordinator, get_sender_for_addr};
use crate::repartidor::messages::*;

use crate::net::redirector::Redirector;

impl Handler<RegisterDelivery> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: RegisterDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!("[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery");
            return;
        }

        println!("[Coordinator Delivery] Received Register/Request orders from {} , location {:?}", msg.address, msg.location);

        let mut sender = get_sender_for_addr(&msg.address);

        match self.registered_deliveries.entry(msg.address.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let state = entry.get();
                match &state.active_order {
                    Some(order)=> {
                        println!("[Coordinator Delivery] Existed Delivery active order is: {:?}", order);
                        sender.do_send(
                            &PreviousActiveOrder::new(order.clone()));                        
                    },
                    None=>{
                        println!("[Coordinator Delivery] Existed Delivery but no active order");
                        sender.do_send(
                            &ListActiveOrders::new(self.pending_orders.values().cloned().collect()));                        
                    }
                };

            },

            std::collections::hash_map::Entry::Vacant(entry) => {
                println!("[Coordinator Delivery] Not registered delivery, adding.");
                entry.insert(DeliveryState::new(None)); // insert returns a mutable reference if needed

                sender.do_send(
                    &ListActiveOrders::new(self.pending_orders.values().cloned().collect()));

            }
        };

    }
}



impl Handler<DispatchOrder> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: DispatchOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!("[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery");
            return;
        }

        println!("[Coordinator Delivery] Received Dispatch order,i.e new order ... {:?} ", msg.order);
    
        self.add_pending(&msg.order);

        println!("NOW GOT {} Pending orders!", self.pending_orders.len());
    }
}


impl Handler<TakeOrder> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: TakeOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!("[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery");
            return;
        }
        println!("[Coordinator Delivery] Received Taker order,i.e from ... {} take {:?}", msg.delivery_adr, msg.order );  

        let mut sender = get_sender_for_addr(&msg.delivery_adr);


        if self.take_order(&msg.delivery_adr, &msg.order) {
            sender.do_send(
                &TakeActionSuccess::new(msg.order.clone())
            )

        } else{
            sender.do_send(
                &TakeActionFailed::with_msg("Not Allowed!")
            )
        }
    }
}

impl Handler<NotifyFinishOrder> for DeliveryCoordinator {
    type Result = ();
    fn handle(&mut self, msg: NotifyFinishOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if !self.manager.has_leader() {
            println!("[Coordinator Delivery] Not yet incorporated to the cluster! Cannot receive requests from delivery");
            return;
        }

        if self.finish_order(&msg.delivery_addr, &msg.order) {
            println!("[Coordinator Delivery] Received Finished order delivery: {} finished: {:?}", msg.delivery_addr, msg.order );  
            //let mut client_sender = get_sender_for_addr(&msg.order.client_adr);
        } else {
            println!("[Coordinator Delivery] Invalid Notify Finish order delivery: {} finished: {:?}", msg.delivery_addr, msg.order );  
        }

        let mut sender = get_sender_for_addr(&msg.delivery_addr);
        sender.do_send(
            &ListActiveOrders::new(self.pending_orders.values().cloned().collect()));                        

    }
}