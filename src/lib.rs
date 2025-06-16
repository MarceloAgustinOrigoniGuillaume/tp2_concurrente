pub mod actors;
pub mod configs;

pub mod common;

pub mod deserial;
pub mod net;
pub mod redirect;
pub mod repartidor;

//#[cfg(feature = "verbose")]

// On 'production' you wrap the modules senders on a fake module
#[cfg(not(feature = "test-utils"))]
pub mod prod;

#[cfg(not(feature = "test-utils"))]
pub mod wrappers {
    pub use crate::prod::cluster_sender;
    pub use crate::prod::distributed_cluster_sender;
    pub use crate::prod::business_logic;
}

// On tests you wrap the test modules on the same fake module, to have same imports.
#[cfg(feature = "test-utils")]
pub mod testing;

#[cfg(feature = "test-utils")]
pub mod wrappers {
    pub use crate::testing::cluster_sender;
    pub use crate::testing::distributed_cluster_sender;
    pub use crate::testing::business_logic;
}
