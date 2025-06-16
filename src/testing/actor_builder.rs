use actix::dev::ToEnvelope;
use actix::prelude::{Actor, Addr, Context, Handler};

use crate::deserial::resolver::*;

use serde::Serialize;

use crate::deserial::event::Event;
use serde::de::DeserializeOwned;
use std::any::type_name;

use crate::testing::actor_tracker_redirector::ActorTrackerRedirector;
use crate::testing::message_tracker::MessageTracker;
use crate::testing::redirect::cluster_event_redirector::ClusterEventRedirector;
use crate::testing::redirect::event_redirector::EventRedirector;
use crate::testing::redirect::redirector_all::RedirectorAll;

use crate::testing::redirect::simple_redirector::SimpleRedirector;

use std::sync::{Arc, RwLock};

use crate::common::signal_messages::*;
use crate::testing::actor_messages::*;
use crate::testing::message_validator::MessageValidator;

use tokio::sync::oneshot;
use tokio::time::{Duration, timeout};
//use tokio::sync::{RwLock};

pub type EndNotifierType = oneshot::Sender<()>;
pub type RedirectorType<T> = Arc<RwLock<ActorTrackerRedirector<T>>>;

#[derive(Debug)]
pub struct NamedActor<T: Actor + Handler<StartActor> + Handler<StopActor>> {
    pub name: String,
    pub addr: Addr<T>,
    end_listener: Option<oneshot::Receiver<()>>,
}

impl<T> NamedActor<T>
where
    T: Actor + Handler<StartActor> + Handler<StopActor>,
{
    pub async fn await_stop(&mut self, timeout_millis: u64) -> bool {
        if let Some(receiver) = self.end_listener.take() {
            let res = timeout(Duration::from_millis(timeout_millis), receiver).await;

            return match res {
                Ok(Ok(_)) => true,
                _ => false,
            };
        }
        // Already finished.
        true
    }
}

pub type SyncDelegateRedirectorType<'a> = std::sync::RwLockReadGuard<'a, dyn RedirectorAll + Send>;
pub type DelegateRedirectorType = Arc<RwLock<dyn RedirectorAll + Send>>;

pub fn DEF_REDIRECTOR() -> DelegateRedirectorType {
    Arc::new(RwLock::new(SimpleRedirector::new()))
}

//#[derive(Debug)]
pub struct ActorBuilder<T: Actor + Handler<StartActor> + Handler<StopActor>> {
    tracker: Addr<MessageTracker>,
    redirector: RedirectorType<T>,
}

impl<T> ActorBuilder<T>
where
    T: Actor + Handler<StartActor> + Handler<StopActor>,
{
    pub fn new(target: Addr<MessageTracker>, resolver: ResolverBuilder<T>) -> Self {
        ActorBuilder {
            tracker: target.clone(),
            redirector: Arc::new(RwLock::new(ActorTrackerRedirector::with(target, resolver))),
        }
    }

    pub fn clone_redirector(&self) -> RedirectorType<T> {
        self.redirector.clone()
    }

    pub fn register_actors(&self, actors: Vec<NamedActor<T>>) -> bool {
        match self.redirector.write() {
            Ok(mut register) => {
                for actor in actors {
                    register.add_external(actor.name.clone(), actor.addr.clone());
                }
                true
            }

            Err(err) => {
                println!("Failed acquire lock {:?}", err);
                false
            }
        }
    }

    pub fn create_named_actors(
        &self,
        creator: fn(usize, RedirectorType<T>) -> NamedActor<T>,
        count: usize,
    ) -> Result<Vec<NamedActor<T>>, bool> {
        match self.redirector.write() {
            Ok(mut register) => {
                let mut res: Vec<NamedActor<T>> = Vec::new();

                for ind in 0..count {
                    let actor = (creator)(ind, self.redirector.clone());

                    register.add_external(actor.name.clone(), actor.addr.clone());
                    res.push(actor);
                }

                Ok(res)
            }

            Err(err) => {
                println!("Failed acquire lock {:?}", err);
                Err(false)
            }
        }
    }

    pub fn create_actors(
        &self,
        creator: fn(usize, String, EndNotifierType, RedirectorType<T>) -> Addr<T>,
        names: &Vec<&str>,
    ) -> Result<Vec<NamedActor<T>>, bool> {
        match self.redirector.write() {
            Ok(mut register) => {
                let mut res: Vec<NamedActor<T>> = Vec::new();

                for ind in 0..names.len() {
                    let name = names[ind].to_string();

                    //tx = write, rx =read
                    let (tx, rx) = oneshot::channel::<()>();

                    let actor = NamedActor {
                        name: name.clone(),
                        addr: (creator)(ind, name.clone(), tx, self.redirector.clone()),
                        end_listener: Some(rx),
                    };

                    register.add_external(name, actor.addr.clone());

                    res.push(actor);
                }

                Ok(res)
            }

            Err(err) => {
                println!("Failed acquire lock {:?}", err);
                Err(false)
            }
        }
    }

    pub fn gen_actors<F: Fn(usize, String, EndNotifierType) -> Addr<T>>(
        &self,
        creator: F,
        names: &Vec<&str>,
    ) -> Result<Vec<NamedActor<T>>, bool> {
        self.gen_actors_str(
            creator,
            &(names.iter().map(|itm| itm.to_string()).collect::<Vec<_>>()),
        )
    }

    pub fn gen_actors_str<F: Fn(usize, String, EndNotifierType) -> Addr<T>>(
        &self,
        creator: F,
        names: &Vec<String>,
    ) -> Result<Vec<NamedActor<T>>, bool> {
        match self.redirector.write() {
            Ok(mut register) => {
                let mut res: Vec<NamedActor<T>> = Vec::new();

                for ind in 0..names.len() {
                    let name = names[ind].clone();

                    //tx = write, rx =read
                    let (tx, rx) = oneshot::channel::<()>();

                    let actor = NamedActor {
                        name: name.clone(),
                        addr: (creator)(ind, name.clone(), tx),
                        end_listener: Some(rx),
                    };

                    register.add_external(name, actor.addr.clone());

                    res.push(actor);
                }

                Ok(res)
            }

            Err(err) => {
                println!("Failed acquire lock {:?}", err);
                Err(false)
            }
        }
    }

    pub async fn get_messages(&self) -> MessageValidator {
        MessageValidator::from(
            (self.tracker.send(GetCheckpoint {}).await)
                .expect("Mailbox was not full, and you should be able to get the current messages"),
        )
    }

    pub fn recreate_actor<F: Fn(EndNotifierType) -> Addr<T>>(
        &mut self,
        actor: &mut NamedActor<T>,
        creator: F,
    ) -> Result<(), bool> {
        match self.redirector.write() {
            Ok(mut register) => {
                //tx = write, rx =read
                let (tx, rx) = oneshot::channel::<()>();

                actor.end_listener = Some(rx);
                actor.addr = (creator)(tx);

                register.add_external(actor.name.clone(), actor.addr.clone());
                Ok(())
            }

            Err(err) => {
                println!("Failed acquire lock {:?}", err);
                Err(false)
            }
        }
    }

    pub async fn start_actors<K>(actors: &Vec<NamedActor<K>>)
    where
        K: Handler<StartActor> + Handler<StopActor>,
        K::Context: ToEnvelope<K, StartActor>,
    {
        for actor in actors {
            println!("Send Start message to actor '{}'", actor.name);
            actor.addr.do_send(StartActor { testing: true });
        }
    }

    pub async fn await_start_actors<K>(actors: &Vec<NamedActor<K>>)
    where
        K: Handler<StartActor> + Handler<StopActor>,
        K::Context: ToEnvelope<K, StartActor>,
    {
        for ind in 0..(actors.len() - 1) {
            let actor = &actors[ind];

            println!("Send Start message to actor '{}' ", actor.name);

            actor.addr.do_send(StartActor { testing: true })
        }

        let actor = &actors[actors.len() - 1];

        println!(
            "Send Start message to actor '{}' and wait since its final. ",
            actor.name
        );

        actor.addr.send(StartActor { testing: true }).await;
    }

    pub async fn start_actors_sequentially<K>(actors: &Vec<NamedActor<K>>)
    where
        K: Handler<StartActor> + Handler<StopActor>,
        K::Context: ToEnvelope<K, StartActor>,
    {
        for actor in actors {
            println!(
                "Send Start message to actor '{}' and wait for it",
                actor.name
            );
            actor.addr.send(StartActor { testing: true }).await;
        }
    }

    pub async fn start_actor<K>(actor: &NamedActor<K>)
    where
        K: Handler<StartActor> + Handler<StopActor>,
        K::Context: ToEnvelope<K, StartActor>,
    {
        println!(
            "Send Start message to actor '{}' and wait for it",
            actor.name
        );
        actor.addr.send(StartActor { testing: true }).await;
    }

    pub fn do_start_actor<K>(actor: &NamedActor<K>)
    where
        K: Handler<StartActor> + Handler<StopActor>,
        K::Context: ToEnvelope<K, StartActor>,
    {
        println!("Send Start message to actor '{}' ", actor.name);
        actor.addr.do_send(StartActor { testing: true })
    }

    pub fn do_stop_actor<K>(actor: &NamedActor<K>)
    where
        K: Handler<StopActor> + Handler<StartActor>,
        K::Context: ToEnvelope<K, StopActor>,
    {
        println!("Send Stop message to actor '{}' ", actor.name);
        actor.addr.do_send(StopActor {})
    }

    pub async fn stop_actor<K>(actor: &mut NamedActor<K>, timeout_millis: u64)
    where
        K: Handler<StopActor> + Handler<StartActor>,
        K::Context: ToEnvelope<K, StopActor>,
    {
        println!(
            "Send Stop message to actor '{}' And wait for it to be handled",
            actor.name
        );
        actor.addr.send(StopActor {}).await;

        println!(
            "Await with timeout {}ms for {} graceful end notification",
            timeout_millis, actor.name
        );
        if !actor.await_stop(timeout_millis).await {
            println!(
                "graceful await of {} stop, failed. Timedout or sender was dropped",
                actor.name
            );
        }
    }
}
