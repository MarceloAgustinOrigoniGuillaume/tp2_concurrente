use actix::prelude::*;
use serde::{Serialize, Deserialize};

use crate::repartidor::messages::Location;

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct ForwardCreateDelivery{
    pub address: String,
    pub location: Location,
}

impl ForwardCreateDelivery {
    pub fn new(address: &String, location: Location) -> Self {
        ForwardCreateDelivery {
            address: address.to_string(),
            location
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct ElectionMessage {
    pub address: String,
    pub number: usize,
}

impl ElectionMessage  {
    pub fn new(address: &String, number: usize) -> Self {
        ElectionMessage  {
            address: address.to_string(),
            number
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct AckMessage {
    pub number: usize,
}

impl AckMessage  {
    pub fn new(number: usize) -> Self {
        AckMessage  {
            number
        }
    }
}

#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct NewLeaderMessage {
    pub address: String,
}

impl NewLeaderMessage  {
    pub fn new(address: &String) -> Self {
        NewLeaderMessage  {
            address: address.to_string(),
        }
    }
}


#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct LeaderHearbeat {
    pub address: String,
}

impl LeaderHearbeat  {
    pub fn new(address: &String) -> Self {
        LeaderHearbeat  {
            address: address.to_string(),
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct NotifyAlive {
}
impl NotifyAlive  {
    pub fn new() -> Self {
        NotifyAlive  {
        }
    }
}


#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct VerifyLeaderIsAlive {
}
impl VerifyLeaderIsAlive  {
    pub fn new() -> Self {
        VerifyLeaderIsAlive  {
        }
    }
}