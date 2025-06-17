use actix::prelude::*;

use crate::wrappers::business_logic::{choose_item, should_do_something};
use crate::wrappers::cluster_sender::ClusterSender;

use crate::common::signal_messages::*;
use crate::repartidor::messages::*;
#[cfg(not(feature = "test-utils"))]
pub const DELAY_NOTIF: u64 = 1000;

#[cfg(not(feature = "test-utils"))]
pub const INIT_TIMEOUT: u64 = 1000;

#[cfg(feature = "test-utils")]
pub const DELAY_NOTIF: u64 = 100;

#[cfg(feature = "test-utils")]
pub const INIT_TIMEOUT: u64 = 100;


pub struct DeliveryActor {
    address: String,
    location: Location,
    sender: ClusterSender,
    active_order: Option<Order>,
    _asked_take_order: bool,
    _joined_cluster: bool,
}

impl DeliveryActor {
    pub fn new(address: &String, location: Location, sender: ClusterSender) -> Self {
        DeliveryActor {
            address: address.to_string(),
            location,
            sender,
            active_order: None,
            _asked_take_order: false,
            _joined_cluster: false,
        }
    }

    fn ask_register(&self) {
        self.sender
            .do_send_any(RegisterDelivery::new(&self.address, self.location));
    }
    fn ask_current_orders(&self) {
        self.sender
            .do_send_any(AskCurrentOrders::new(&self.address, self.location));
    }

    fn send_take_order(&mut self, order: &Order) {
        println!(
            "[Repartidor] SEND Take order {:?} my Loc {:?}",
            order, self.location
        );
        self._asked_take_order = true;
        self.sender
            .do_send_any(TakeOrder::new(self.address.clone(), order.clone()));
    }
}

impl Actor for DeliveryActor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {}
    fn stopped(&mut self, _ctx: &mut Self::Context) {
        self.sender.on_stop(&self.address);
    }
}

impl Handler<StopActor> for DeliveryActor {
    type Result = ();
    fn handle(&mut self, _msg: StopActor, _ctx: &mut Context<Self>) -> Self::Result {
        _ctx.stop();
    }
}

impl Handler<StartActor> for DeliveryActor {
    type Result = (); //ResponseActFuture<Self, ()>;
    fn handle(&mut self, _msg: StartActor, _ctx: &mut Context<Self>) -> Self::Result {
        _ctx.address().do_send(AttemptJoinMessage { counter: 1 });
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct AttemptJoinMessage {
    counter: usize,
}

impl Handler<AttemptJoinMessage> for DeliveryActor {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: AttemptJoinMessage, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Repartidor] Attempt n{} to connect to cluster",
            msg.counter
        );
        self.ask_register();
        let count = msg.counter;

        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(INIT_TIMEOUT)).await;
                count + 1
            }
            .into_actor(self)
            .map(|next_count, this, _ctx| {
                if this._joined_cluster {
                    return;
                }
                _ctx.address().do_send(AttemptJoinMessage {
                    counter: next_count,
                });
            }),
        )
    }
}

impl Handler<PreviousDeliveryState> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: PreviousDeliveryState, _ctx: &mut Context<Self>) -> Self::Result {
        if self._joined_cluster {
            println!(
                "[Repartidor] Received Recover state when already joined? Ignore.. {:?} ",
                msg.state
            );
            return;
        }
        self._joined_cluster = true;

        match msg.state.active_order {
            Some(ref order) => {
                println!(
                    "[Repartidor] Recovered previous order state: {:?} ",
                    msg.state
                );
                self.active_order = Some(order.clone());
                _ctx.address().do_send(CheckDeliveryProgress { counter: 0 });
            }
            None => {
                println!(
                    "[Repartidor] Recovered previous state NO order {:?} ",
                    msg.state
                );
                self.ask_current_orders();
            }
        };
    }
}

impl Handler<ListActiveOrders> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: ListActiveOrders, _ctx: &mut Context<Self>) -> Self::Result {
        if self._asked_take_order {
            return;
        }

        println!(
            "[Repartidor] Got to choose active order from ... count orders: {} ",
            msg.orders.len()
        );

        if let Some(order) = choose_item(&msg.orders) {
            self.send_take_order(order)
        }
    }
}

impl Handler<TakeActionFailed> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: TakeActionFailed, _ctx: &mut Context<Self>) -> Self::Result {
        self._asked_take_order = false;

        if msg.msg == ERROR_ALREADY_TAKEN {
            println!(
                "[Repartidor] Take Action Failed: {}, ask active orders.",
                msg.msg
            );
            self.ask_current_orders();
        } else if self.active_order.is_none() {
            println!(
                "[Repartidor] Take Action Failed: {}, ask refresh status",
                msg.msg
            );
            self.sender
                .do_send_any(DeliveryAliveResponse::new(&self.address, true));
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct CheckDeliveryProgress {
    counter: usize,
}

impl Handler<TakeActionSuccess> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: TakeActionSuccess, _ctx: &mut Context<Self>) -> Self::Result {
        println!(
            "[Repartidor] Take Action Succeed!!!! Active send of: {:?}",
            msg.order
        );
        self.active_order = Some(msg.order.clone());

        _ctx.address().do_send(CheckDeliveryProgress { counter: 0 });
    }
}

const FINAL_COUNTS: usize = 4;

impl Handler<CheckDeliveryProgress> for DeliveryActor {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: CheckDeliveryProgress, _ctx: &mut Context<Self>) -> Self::Result {
        if msg.counter == FINAL_COUNTS {
            println!(
                "[Repartidor] Delivery finished! order: {:?}",
                self.active_order
            );

            // Notify cluster coordinators finished
            if let Some(order) = &self.active_order {
                self.sender
                    .do_send_any(NotifyFinishOrder::new(&self.address, order.clone()));
                self.active_order = None;
            }

            return Box::pin(async move {}.into_actor(self));
        }

        println!(
            "[Repartidor] Checking delivery progress, and notifying! curr counter: {}",
            msg.counter
        );

        let count = msg.counter;
        Box::pin(
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(DELAY_NOTIF)).await;
                // Move location or some logic?

                count + 1
            }
            .into_actor(self)
            .map(|next_count, _self_actor, _ctx| {
                _ctx.address().do_send(CheckDeliveryProgress {
                    counter: next_count,
                })
            }),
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
            if should_refresh {
                self._joined_cluster = false; // Reset/asume not joined  to not ignore the response
            }

            self.sender
                .do_send_any(DeliveryAliveResponse::new(&self.address, should_refresh));
        } else {
            if self.active_order.is_some() {
                self.active_order = None; // Throw current order.
            } else {
                self._asked_take_order = false; // Just in case a failed TakeOrder Error was not received. 
            }

            self.sender
                .do_send_any(DeliveryAliveResponse::new(&self.address, true));
        }
    }
}

impl Handler<NotifyPendingOrder> for DeliveryActor {
    type Result = ();

    fn handle(&mut self, msg: NotifyPendingOrder, _ctx: &mut Context<Self>) -> Self::Result {
        if self.active_order.is_some() {
            return;
        }

        if self._asked_take_order {
            return;
        }
        let take_order: bool = should_do_something(); // randomly true or false? Or on tests it is true or so.
        println!(
            "[Repartidor] Received Notif new pending order ... try take? {}",
            take_order
        );

        if take_order {
            self.send_take_order(&msg.order)
        }
    }
}
