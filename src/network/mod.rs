//! Сетевой слой P2P: главный цикл `Swarm`, каталог пиров, протокол обмена и signaling-клиент.

pub mod event_loop;
pub mod model;
pub mod peer_catalog;
pub mod signaling;
pub mod swarm;
pub mod upnp;
