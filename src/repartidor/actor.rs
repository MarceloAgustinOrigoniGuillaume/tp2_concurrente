use actix::prelude::*;

use crate::common::redirect_actor::*;

use crate::repartidor::messages::*;

use rand::thread_rng;
use rand::prelude::SliceRandom;


const DELAY_NOTIF:u64 = 1000;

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
            location,
            coordinators,
            active_order: None
            //last_message_info: "".to_string(),
            //message_count: 0,
        }
    }

    fn ask_register(&self){
        let msg = RegisterDelivery::new(&self.address, self.location);
        
        self.coordinators[0].do_send(
                    NotifyRemoteMessage::from(&msg)
                );
    }
    fn ask_current_orders(&self){
        let msg = AskCurrentOrders::new(&self.address, self.location);
        
        self.coordinators[0].do_send(
                    NotifyRemoteMessage::from(&msg)
                );
    }



    fn send_take_order(&self, order: &Order){
        
        //tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        println!("[Repartidor] TRY TAKE {:?} ", order);

        let msg = TakeOrder::new(self.address.clone(), order.clone());

        self.coordinators[0].do_send(NotifyRemoteMessage::from(&msg));
    }
}

impl Actor for DeliveryActor {
    type Context = Context<Self>;


    fn started(&mut self, _ctx: &mut Self::Context) {
        self.ask_register();
    }
}




impl Handler<PreviousDeliveryState> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: PreviousDeliveryState, _ctx: &mut Context<Self>) -> Self::Result {
        match msg.state.active_order {
            Some(ref order)=>{
                println!("[Repartidor] Recovered previous order state: {:?} ", msg.state);
                self.active_order = Some(order.clone());
                _ctx.address().do_send(CheckDeliveryProgress{counter:0});
            },
            None =>{
                println!("[Repartidor] Recovered previous state NO order {:?} ", msg.state);
                self.ask_current_orders();
            }
        };

    }
}



impl Handler<ListActiveOrders> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: ListActiveOrders, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Got to choose active order from ... count orders: {} ", msg.orders.len());

        if let Some(order) = msg.orders.choose(&mut thread_rng()) {
            self.send_take_order(order)
        }
    }
}


impl Handler<TakeActionFailed> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: TakeActionFailed, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Take Action Failed!!! Reason? {} ... refetch", msg.msg);
        self.ask_current_orders();
    }
}






#[derive(Message)]
#[rtype(result = "()")] 
pub struct CheckDeliveryProgress {
    counter: usize
}


impl Handler<TakeActionSuccess> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: TakeActionSuccess, _ctx: &mut Context<Self>) -> Self::Result {
        println!("[Repartidor] Take Action Succeed!!!! Active send of: {:?}", msg.order);
        self.active_order = Some(msg.order.clone());

        _ctx.address().do_send(CheckDeliveryProgress{counter:0});
    }
}



const FINAL_COUNTS:usize = 4;

impl Handler<CheckDeliveryProgress> for DeliveryActor {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: CheckDeliveryProgress, _ctx: &mut Context<Self>) -> Self::Result {
        if msg.counter == FINAL_COUNTS {
            println!("[Repartidor] Delivery finished! order: {:?}", self.active_order);

            // Notify cluster coordinators finished
            match &self.active_order {
                Some(order)=>{
                    self.coordinators[0].do_send(NotifyRemoteMessage::from(
                                        &NotifyFinishOrder::new(&self.address, order.clone())));
                    self.active_order= None;
                },
                _=>{}
            }


            return Box::pin(async move {}.into_actor(self))
        }
        
        println!("[Repartidor] Checking delivery progress, and notifying! curr counter: {}", msg.counter);

        let count = msg.counter;
        Box::pin(
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(DELAY_NOTIF)).await;
            // Move location or some logic?

            return count+1
        }.into_actor(self)
            .map(|next_count, _self_actor, _ctx| {
                _ctx.address().do_send(CheckDeliveryProgress{counter:next_count})
            })
        )
    }
}



// When no action happens after long time, the coordinator sends a check for checking wether is alive
// Also as a remainder of wether they have an active order or not.
// So they can see If they ask for a refresh of pending orders.
impl Handler<DeliveryAliveCheck> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: DeliveryAliveCheck, _ctx: &mut Context<Self>) -> Self::Result {

        if msg.has_order {

            let should_refresh = self.active_order.is_none();
            self.coordinators[0].do_send(NotifyRemoteMessage::from(
                                &DeliveryAliveResponse::new(&self.address, should_refresh)));            
        } else{
            if self.active_order.is_some() {
                self.active_order = None; // Throw current order.
            }

            self.coordinators[0].do_send(NotifyRemoteMessage::from(
                                &DeliveryAliveResponse::new(&self.address, true)));            

        }

    }
}

