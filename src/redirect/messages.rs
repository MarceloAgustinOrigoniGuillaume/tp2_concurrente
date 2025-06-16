use actix::prelude::*;

use serde_json;

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::any::type_name;

use crate::deserial::event::Event;

use crate::deserial::message_sender::MessageSender;
use crate::net::tcp_sender::MultiTcpSender;

pub async fn send_event(addr: String, event: &Event) -> bool {
    match MultiTcpSender::new(addr).await {
        Ok(mut connection) => {
            connection.send_event(event.clone()).await;
            true
        }

        Err(_) => {
            // println!(error)?
            false
        }
    }
}

fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}

///
/// MESSAGES COORDINATORS
///

#[derive(Message)]
#[rtype(result = "()")]
pub struct RecoveredMessage {
    pub index: usize,
}

impl RecoveredMessage {
    pub fn name_type(index: usize) -> String {
        return format!("{}({})", type_name::<Self>(), index);
    }
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct BroadCastMessage {
    pub skipped: usize,
    pub kind: String,
    pub payload: String,
}

impl BroadCastMessage {
    pub fn from<T: Message + DeserializeOwned + Serialize>(message: &T) -> Self {
        BroadCastMessage {
            kind: type_name::<T>().to_string(),
            skipped: 0,
            payload: to_json_string(message)
                .expect("Serializable should serialize without errors."),
        }
    }

    pub fn from_event(event: &Event) -> Self {
        BroadCastMessage {
            kind: event.event_type.clone(),
            skipped: 0,
            payload: event.data.clone(),
        }
    }

    pub fn to_event(&self) -> Event {
        Event::new(&self.kind, &self.payload)
    }

    pub fn name_type(index: usize) -> String {
        return format!("{}({})", type_name::<Self>(), index);
    }
}

#[derive(Message)]
#[rtype(result = "bool")]
pub struct UnicastMessage {
    pub index: usize,
    pub kind: String,
    pub payload: String,
}

impl UnicastMessage {
    pub fn from<T: Message + DeserializeOwned + Serialize>(index: usize, message: &T) -> Self {
        UnicastMessage {
            kind: type_name::<T>().to_string(),
            index,
            payload: to_json_string(message)
                .expect("Serializable should serialize without errors."),
        }
    }

    pub fn from_event(index: usize, event: &Event) -> Self {
        UnicastMessage {
            kind: event.event_type.clone(),
            index,
            payload: event.data.clone(),
        }
    }

    pub fn to_event(&self) -> Event {
        Event::new(&self.kind, &self.payload)
    }
    pub fn name_type(index: usize) -> String {
        return format!("{}({})", type_name::<Self>(), index);
    }
}

// Mainly used by clients/not coordinators.
#[derive(Message, Debug, Clone)]
#[rtype(result = "bool")]
pub struct AnycastMessage {
    pub kind: String,
    pub payload: String,
}

impl AnycastMessage {
    pub fn from<T: Message + DeserializeOwned + Serialize>(message: &T) -> Self {
        AnycastMessage {
            kind: type_name::<T>().to_string(),
            payload: to_json_string(message)
                .expect("Serializable should serialize without errors."),
        }
    }

    pub fn try_from<T: Message + DeserializeOwned + Serialize>(
        message: &T,
    ) -> serde_json::Result<Self> {
        match to_json_string(message) {
            Ok(data) => {
                Ok(AnycastMessage {
                    //
                    kind: type_name::<T>().to_string(),
                    payload: data,
                })
            }
            Err(err) => Err(err),
        }
    }

    pub fn from_event(event: &Event) -> Self {
        AnycastMessage {
            kind: event.event_type.clone(),
            payload: event.data.clone(),
        }
    }

    pub fn to_event(&self) -> Event {
        Event::new(&self.kind, &self.payload)
    }

    pub fn new<T: Serialize>(kind: &str, data: &T) -> Self {
        AnycastMessage {
            kind: kind.to_string(),
            payload: to_json_string(data).expect("Serializable should serialize without errors."),
        }
    }
}
