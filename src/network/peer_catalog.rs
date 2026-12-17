//! Каталог обнаруженных по mDNS пиров и их известных сетевых адресов.

use libp2p::{Multiaddr, PeerId};
use std::collections::{HashMap, HashSet};

/// Хранилище известных адресов удалённых пиров с автоматической дедупликацией.
#[derive(Debug)]
pub struct PeerCatalog {
    local_peer_id: PeerId,
    peers: HashMap<PeerId, HashSet<Multiaddr>>,
}

impl PeerCatalog {
    /// Создаёт каталог для указанного локального `PeerId`.
    pub fn new(local_peer_id: PeerId) -> Self {
        Self {
            local_peer_id,
            peers: HashMap::new(),
        }
    }

    /// Возвращает карту известных удалённых пиров и их адресов.
    pub fn peers(&self) -> &HashMap<PeerId, HashSet<Multiaddr>> {
        &self.peers
    }

    /// Регистрирует новый адрес пира; игнорирует локальный `PeerId` и дубликаты.
    pub fn discover(&mut self, peer_id: PeerId, address: Multiaddr) -> bool {
        if self.local_peer_id == peer_id {
            false
        } else {
            self.peers.entry(peer_id).or_default().insert(address)
        }
    }

    /// Удаляет устаревший адрес пира и удаляет пира, если у него не осталось адресов.
    pub fn expire(&mut self, peer_id: &PeerId, address: &Multiaddr) -> bool {
        let Some(addresses) = self.peers.get_mut(peer_id) else {
            return false;
        };

        let removed = addresses.remove(address);
        if addresses.is_empty() {
            self.peers.remove(peer_id);
        }

        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::identity;

    fn test_peer_id() -> PeerId {
        identity::Keypair::generate_ed25519().public().to_peer_id()
    }

    /// Проверяет корректное добавление нового пира и его адреса.
    #[test]
    fn discover_adds_a_new_peer_address() -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;

        let mut catalog = PeerCatalog::new(local_peer);
        let changed = catalog.discover(remote_peer, address);

        assert!(changed);
        assert!(catalog.peers().contains_key(&remote_peer));

        assert_eq!(catalog.peers().len(), 1);
        let addrs = catalog
            .peers()
            .get(&remote_peer)
            .ok_or("remote peer missing")?;
        assert_eq!(addrs.len(), 1);
        Ok(())
    }

    /// Проверяет корректную работу с добавлением дублирующихся пиров.
    #[test]
    fn discover_ignores_duplicate_address() -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;

        let mut catalog = PeerCatalog::new(local_peer);

        assert!(catalog.discover(remote_peer, address.clone()));
        assert!(!catalog.discover(remote_peer, address));

        let addresses = catalog
            .peers()
            .get(&remote_peer)
            .ok_or("remote peer missing")?;
        assert_eq!(catalog.peers().len(), 1);
        assert_eq!(addresses.len(), 1);
        Ok(())
    }

    /// Проверяет корректное добавление нескольких разных адресов для одного пира.
    #[test]
    fn ensure_discover_adds_several_addresses() -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address_1: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;
        let address_2: Multiaddr = "/ip4/192.168.1.12/tcp/5001".parse()?;

        let mut catalog = PeerCatalog::new(local_peer);

        assert!(catalog.discover(remote_peer, address_1.clone()));
        assert!(catalog.discover(remote_peer, address_2.clone()));

        let addresses = catalog
            .peers()
            .get(&remote_peer)
            .ok_or("remote peer missing")?;
        assert_ne!(addresses.get(&address_1), addresses.get(&address_2));
        assert_eq!(addresses.len(), 2);
        Ok(())
    }

    /// Проверяет корректное отсутствие добавления локального PeerId.
    #[test]
    fn discover_ignores_local_peer() -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let address: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;
        let mut catalog = PeerCatalog::new(local_peer);

        assert!(!catalog.discover(local_peer, address));
        assert_eq!(catalog.peers().get(&local_peer), None);
        Ok(())
    }

    /// Проверяет корректное удаление одного адреса из двух.
    #[test]
    fn expire_deletes_only_one_address() -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address_1: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;
        let address_2: Multiaddr = "/ip4/192.168.1.12/tcp/5001".parse()?;

        let mut catalog = PeerCatalog::new(local_peer);

        catalog.discover(remote_peer, address_1.clone());
        catalog.discover(remote_peer, address_2.clone());

        assert_eq!(
            catalog
                .peers()
                .get(&remote_peer)
                .ok_or("remote peer missing")?
                .len(),
            2
        );
        assert!(catalog.expire(&remote_peer, &address_1));
        let remaining = catalog
            .peers()
            .get(&remote_peer)
            .ok_or("remaining addresses missing")?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining.get(&address_2), Some(&address_2));
        Ok(())
    }

    /// Проверяет корректное удаление PeerId при удалении его последнего адреса.
    #[test]
    fn expire_deletes_peer_with_deleted_last_address() -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address: Multiaddr = "/ip4/192.168.1.12/tcp/5001".parse()?;

        let mut catalog = PeerCatalog::new(local_peer);
        catalog.discover(remote_peer, address.clone());

        assert_eq!(
            catalog
                .peers()
                .get(&remote_peer)
                .ok_or("remote peer missing")?
                .len(),
            1
        );
        assert!(catalog.expire(&remote_peer, &address));
        assert_eq!(catalog.peers().get(&remote_peer), None);
        Ok(())
    }

    /// Проверяет попытку удаления адреса неизвестного пира.
    #[test]
    fn delete_unknown_peer_address_dont_delete_anything() -> Result<(), Box<dyn std::error::Error>>
    {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address: Multiaddr = "/ip4/192.168.1.12/tcp/5001".parse()?;
        let mut catalog = PeerCatalog::new(local_peer);

        assert!(!catalog.expire(&remote_peer, &address));
        assert_eq!(catalog.peers().get(&remote_peer), None);
        Ok(())
    }

    /// Проверяет попытку удаления неизвестного адреса известного пира.
    #[test]
    fn delete_unknown_address_for_known_peer_dont_delete_anything()
    -> Result<(), Box<dyn std::error::Error>> {
        let local_peer = test_peer_id();
        let remote_peer = test_peer_id();

        let address_1: Multiaddr = "/ip4/192.168.1.10/tcp/5001".parse()?;
        let address_2: Multiaddr = "/ip4/192.168.1.12/tcp/5001".parse()?;

        let mut catalog = PeerCatalog::new(local_peer);

        catalog.discover(remote_peer, address_1.clone());
        assert!(!catalog.expire(&remote_peer, &address_2));
        assert!(
            catalog
                .peers()
                .get(&remote_peer)
                .ok_or("remote peer missing")?
                .contains(&address_1)
        );
        Ok(())
    }
}
