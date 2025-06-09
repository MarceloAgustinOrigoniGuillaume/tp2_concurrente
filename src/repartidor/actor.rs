use actix::prelude::*;

use crate::common::redirect_actor::*;

use crate::repartidor::messages::*;

type Location = (i32, i32);

// Define the actor
pub struct DeliveryActor {
    address: String,
    location: Location,
    coordinators: Vec<Addr<RedirectActor>>,

    active_order: Option<Order>,    

    //last_message_info: String,
    //message_count : u32,
}

impl DeliveryActor {
    pub fn new(address: &String, location: Location, coordinators: Vec<Addr<RedirectActor>>) -> Self {
        DeliveryActor {
            address: address.to_string(),
            location:location,
            coordinators: coordinators,
            active_order: None
            //last_message_info: "".to_string(),
            //message_count: 0,
        }
    }

    fn send_take_order(&self, order: Order){
        let msg = TakeOrder::new(self.address.clone(), order.clone());

        self.coordinators
            .iter()
            .for_each(|coordinator| {
                coordinator.do_send(
                    NotifyRemoteMessage::from(&msg)
                );
            });
    }
}

impl Actor for DeliveryActor {
    type Context = Context<Self>;


    fn started(&mut self, _ctx: &mut Self::Context) {
        let msg = RegisterDelivery::new(&self.address, self.location);
        
        self.coordinators
            .iter()
            .for_each(|coordinator| {
                coordinator.do_send(
                    NotifyRemoteMessage::from(&msg)
                );
            });
    }
}




impl Handler<PreviousActiveOrder> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: PreviousActiveOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Recovered previous active order... {:?} ", msg.order);
        self.active_order = Some(msg.order.clone());
    }
}



impl Handler<ListActiveOrders> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: ListActiveOrders, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Got to choose active order from ... {:?} ", msg.orders);

    }
}




/*
impl Handler<PrintMessage> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: PrintMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] PrintMessage: {} count curr: {} == {}", msg.message, self.message_count, msg.message == "SEND");
        self.last_message_info = msg.message.clone();
        self.message_count += 1;

        self.nodes.do_send(NotifyRemoteMessage::new("NOT HANDLED", &msg));            
    }
}
*/