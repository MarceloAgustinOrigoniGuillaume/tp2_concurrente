use actix::prelude::*;

use std::collections::HashMap;

use crate::common::redirect_actor::*;
use crate::repartidor::messages::*;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;


type Location = (i32, i32);
type TypeID = u64;

// Define the actor
pub struct DeliveryCoordinator {
    coordinator_peers: Vec<Addr<RedirectActor>>,
    registered_deliveries: HashMap<String, Location>,
    taken_orders: HashMap<String, Order>,
    

    //pending_orders_indexs: HashMap<TypeID, usize>,
    pending_orders: HashMap<TypeID, Order>, //Vec<Order>,
}

impl DeliveryCoordinator {
    pub fn new(coordinator_peers: Vec<Addr<RedirectActor>>) -> Self {
        DeliveryCoordinator {
            coordinator_peers: coordinator_peers,
            registered_deliveries: HashMap::new(),
            taken_orders: HashMap::new(),
            pending_orders: HashMap::new(),
        }
    }

    fn add_pending(&mut self, order : &Order){

        self.pending_orders.insert(DeliveryCoordinator::get_order_id(order), order.clone());
        /*
        self.pending_orders.entry(
            DeliveryCoordinator::get_order_id(order),
        ).or_insert_with(|| {
            let ind = self.pending_orders.len();
            self.pending_orders.push(order.clone());
            ind
        });
        */
    }

    fn take_order(&mut self, order : &Order) -> bool{

        if let Some(value) = self.pending_orders.remove(&DeliveryCoordinator::get_order_id(order)) {
            println!("[Coordinator Delivery] took order? {:?}",value);
            return true;
        }    

        println!("[Coordinator Delivery] Order not found at remove");
        false
    }




    pub fn get_sender_actor(&self, adr: &String) -> Addr<RedirectActor>{
        RedirectActor::new_string(adr).start()
    }

    pub fn get_order_id(order: &Order) -> TypeID {
        let mut hasher = DefaultHasher::new();

        order.client_adr.hash(&mut hasher);
        order.restaurant_location.hash(&mut hasher); 
        // skip client_location, assumed not needed.

        hasher.finish()
    }
}

// Implement the Actor trait for your actor
impl Actor for DeliveryCoordinator {
    type Context = Context<Self>; // This is the actor’s execution context

    fn started(&mut self, _ctx: &mut Self::Context) {
        println!("[Coordinator Delivery] Started should check for leader and/or a copy of data?");
    }
}


//if self.pending_orders.contains_key(&msg.restaurante) {

impl Handler<RegisterDelivery> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: RegisterDelivery, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Register ... {} , location {:?}", msg.address, msg.location);

        let target = self.get_sender_actor(&msg.address);

        target.do_send( NotifyRemoteMessage::from(
            &ListActiveOrders::new(self.pending_orders.values().cloned().collect())
            )
        )
    }
}



impl Handler<DispatchOrder> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: DispatchOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Dispatch order,i.e new order ... {:?} ", msg.order);
    
        self.add_pending(&msg.order);

        println!("NOW GOT {} Pending orders!", self.pending_orders.len());
    }
}

