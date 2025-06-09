use actix::prelude::*;

use crate::common::redirect_actor::*;

use crate::repartidor::messages::*;

use rand::thread_rng;
use rand::prelude::SliceRandom;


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

    fn ask_register(&self){
        let msg = RegisterDelivery::new(&self.address, self.location);
        
        self.coordinators
            .iter()
            .for_each(|coordinator| {
                coordinator.do_send(
                    NotifyRemoteMessage::from(&msg)
                );
            });
    }

    fn send_take_order(&self, order: &Order){
        
        //tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        println!("[Repartidor] TRY TAKE {:?} ", order);

        let msg = TakeOrder::new(self.address.clone(), order.clone());

        self.coordinators[0].do_send(NotifyRemoteMessage::from(&msg));
        /*
        self.coordinators
            .iter()
            .for_each(|coordinator| {
                coordinator.do_send(
                    NotifyRemoteMessage::from(&msg)
                );
            });
        */
    }
}

impl Actor for DeliveryActor {
    type Context = Context<Self>;


    fn started(&mut self, _ctx: &mut Self::Context) {
        self.ask_register();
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
        println!("[Repartidor] Got to choose active order from ... count orders: {} ", msg.orders.len());

        if let Some(order) = msg.orders.choose(&mut thread_rng()) {
            self.send_take_order(&order)
        }
    }
}


impl Handler<TakeActionFailed> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: TakeActionFailed, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Take Action Failed!!! Reason? {} ... refetch", msg.msg);
        self.ask_register();
    }
}

impl Handler<TakeActionSuccess> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: TakeActionSuccess, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Take Action Succeed!!!! Active send of: {:?}", msg.order);
        self.active_order = Some(msg.order.clone());
        println!("[Repartidor] ... Should sleep or something? mimic sleep.. but ... it ... is not async!");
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