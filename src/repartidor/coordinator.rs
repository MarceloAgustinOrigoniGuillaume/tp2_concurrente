use actix::prelude::*;

use std::collections::HashMap;

use crate::common::redirect_actor::*;
use crate::repartidor::messages::*;

use std::collections::hash_map::DefaultHasher;
use std::hash::Hasher;
use std::hash::Hash;

use rand::thread_rng;
use rand::Rng;

use rand::prelude::SliceRandom;


type Location = (i32, i32);
type TypeID = u64;

// Define the actor
pub struct DeliveryCoordinator {
    coordinator_peers: Vec<Addr<RedirectActor>>,
    registered_deliveries: HashMap<String, Option<Order>>,

    //pending_orders_indexs: HashMap<TypeID, usize>,
    pending_orders: HashMap<TypeID, Order>, //Vec<Order>,
    count_act: i32
}

impl DeliveryCoordinator {
    pub fn new(coordinator_peers: Vec<Addr<RedirectActor>>) -> Self {
        DeliveryCoordinator {
            coordinator_peers: coordinator_peers,
            registered_deliveries: HashMap::new(),
            //taken_orders: HashMap::new(),
            pending_orders: HashMap::new(),
            count_act:4,
        }
    }

    fn should_allow()->bool{
        let mut rng = rand::thread_rng();

        let allow: bool = rng.r#gen(); // randomly true or false

        allow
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

    fn take_order(&mut self, delivery_adr: &String, order : &Order) -> bool{
        let id = DeliveryCoordinator::get_order_id(order);
        if self.pending_orders.contains_key(&id) {
            self.count_act+=1;
            self.add_pending(&Order::new(&"127.0.0.1:10000".to_string(), (self.count_act,self.count_act), (3,3)));

        //if let Some(value) = self.pending_orders.remove(&id) {
            if DeliveryCoordinator::should_allow() {
                let _ = self.pending_orders.remove(&id);
                println!("[Coordinator Delivery] took order? {:?}",order);

                self.registered_deliveries.insert(delivery_adr.to_string(), Some(order.clone()));

                return true;
            }

            println!("[Coordinator Delivery] Randomly blocked TAKE!?");

            return false;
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
        println!("[Coordinator Delivery] Received Register/Request orders from {} , location {:?}", msg.address, msg.location);


        let target = self.get_sender_actor(&msg.address);

        match self.registered_deliveries.entry(msg.address.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                match entry.get() {
                    Some(order)=> {
                        println!("[Coordinator Delivery] Existed Delivery active order is: {:?}", order);
                        target.do_send( NotifyRemoteMessage::from(
                            &PreviousActiveOrder::new(order.clone())
                            )
                        );                        
                    },
                    None=>{
                        println!("[Coordinator Delivery] Existed Delivery but no active order");
                        target.do_send( NotifyRemoteMessage::from(
                            &ListActiveOrders::new(self.pending_orders.values().cloned().collect())
                            )
                        );                        
                    }
                };

            },

            std::collections::hash_map::Entry::Vacant(entry) => {
                println!("[Coordinator Delivery] Not registered delivery, adding.");
                entry.insert(None); // insert returns a mutable reference if needed

                target.do_send( NotifyRemoteMessage::from(
                    &ListActiveOrders::new(self.pending_orders.values().cloned().collect())
                    )
                );

            }
        };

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


impl Handler<TakeOrder> for DeliveryCoordinator {
    type Result = ();

    fn handle(&mut self, msg: TakeOrder, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Coordinator Delivery] Received Taker order,i.e from ... {} take {:?}", msg.delivery_adr, msg.order );  

        let target = self.get_sender_actor(&msg.delivery_adr);


        if self.take_order(&msg.delivery_adr, &msg.order) {
            target.do_send( NotifyRemoteMessage::from(
                &TakeActionSuccess::new(msg.order.clone())
                )
            )

        } else{
            target.do_send(NotifyRemoteMessage::from(
                &TakeActionFailed::with_msg("Not Allowed!")
                )
            )
        }
    }
}

