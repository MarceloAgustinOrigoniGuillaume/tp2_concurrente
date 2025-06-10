use actix::prelude::*;

use crate::net::cluster_sender::ClusterSender;
use crate::repartidor::messages::*;

use rand::thread_rng;
use rand::prelude::SliceRandom;


const DELAY_NOTIF:u64 = 1000;

pub struct DeliveryActor {
    address: String,
    location: Location,
    sender: ClusterSender,
    active_order: Option<Order>,
}

impl DeliveryActor {
    pub fn new(address: &String, location: Location, sender: ClusterSender) -> Self {
        DeliveryActor {
            address: address.to_string(),
            location,
            sender: sender,
            active_order: None
        }
    }

    fn ask_register(&self){
        self.sender.do_send_any(RegisterDelivery::new(&self.address, self.location));
    }
    fn ask_current_orders(&self){
        self.sender.do_send_any(AskCurrentOrders::new(&self.address, self.location));
    }

    fn send_take_order(&self, order: &Order){
        println!("[Repartidor] TRY TAKE {:?} ", order);
        self.sender.do_send_any(TakeOrder::new(self.address.clone(), order.clone()));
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
                    self.sender.do_send_any(NotifyFinishOrder::new(&self.address, order.clone()));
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
            self.sender.do_send_any(DeliveryAliveResponse::new(&self.address, should_refresh));            
        } else{
            if self.active_order.is_some() {
                self.active_order = None; // Throw current order.
            }

            self.sender.do_send_any(DeliveryAliveResponse::new(&self.address, true));            

        }

    }
}

