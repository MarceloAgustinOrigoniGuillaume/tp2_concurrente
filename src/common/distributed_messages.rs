use actix::prelude::*;
use serde::{Serialize, Deserialize};



#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct RegisterDistributedNode {
    pub address: String,
}

impl RegisterDistributedNode  {
    pub fn new(address: String) -> Self {
        RegisterDistributedNode  {
            address,
        }
    }
}
/*
// La respuesta a RegisterDistributedNode que se manda al inicio de un nodo coordinador 
// Es especifica a cada nodo! Pero se presenta una posibilidad
// Que sea lider vacio para decir no hay lider! O que no se responda! hay varias posibilidades
#[derive(Message, Serialize, Deserialize)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct DistributedNodeState {
    pub leader: String, 
    pub orders: Vec<Order>
}

*/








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





// Messages to actors themselves to signal actions.
#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct NotifyAlive {
}
impl Default for NotifyAlive {
    fn default() -> Self {
        Self::new()
    }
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
impl Default for VerifyLeaderIsAlive {
    fn default() -> Self {
        Self::new()
    }
}

impl VerifyLeaderIsAlive  {
    pub fn new() -> Self {
        VerifyLeaderIsAlive  {
        }
    }
}

#[derive(Message)]
#[rtype(result = "()")] // Or another type, like Result<_, _>
pub struct RestartLeaderElection {
}
impl Default for RestartLeaderElection {
    fn default() -> Self {
        Self::new()
    }
}

impl RestartLeaderElection  {
    pub fn new() -> Self {
        RestartLeaderElection  {
        }
    }
}
