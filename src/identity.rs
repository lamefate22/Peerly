//! Криптографическая идентичность локального узла Peerly (`identity.key`).

use crate::errors::{Crypto, FileSystem, PeerlyError};
use libp2p::{PeerId, identity::Keypair};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

const IDENTITY_PATH: &str = "identity.key";

/// Криптографическая идентичность локального узла (Ed25519-ключ и производный `PeerId`).
pub struct Identity {
    keypair: Keypair,
    peer_id: PeerId,
}

impl Identity {
    /// Возвращает вычисленный `PeerId` локального узла.
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Извлекает пару ключей и `PeerId`, передавая владение ключом в `Swarm`.
    pub fn into_parts(self) -> (Keypair, PeerId) {
        (self.keypair, self.peer_id)
    }
    /// Генерирует новый Ed25519-ключ и атомарно сохраняет его в `identity.key`.
    /// Существующий файл ключа не перезаписывается.
    pub fn new(dir: &Path) -> Result<Self, PeerlyError> {
        let identity: PathBuf = dir.join(IDENTITY_PATH);
        let keypair: Keypair = Keypair::generate_ed25519();
        let peer_id: PeerId = PeerId::from_public_key(&keypair.public());
        let keypair_proto: Vec<u8> = keypair
            .to_protobuf_encoding()
            .map_err(Crypto::EncodeIdentity)?;

        // create_new(true) гарантирует отказ при уже существующем identity.key.
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&identity).map_err(|source| FileSystem::Write {
            path: identity.clone(),
            source,
        })?;

        if let Err(source) = file
            .write_all(&keypair_proto)
            .and_then(|()| file.sync_all())
        {
            drop(file);
            // Best-effort очистка частично записанного файла ключа при ошибке записи.
            let _ = fs::remove_file(&identity);
            return Err(FileSystem::Write {
                path: identity,
                source,
            }
            .into());
        }

        Ok(Self { keypair, peer_id })
    }

    /// Загружает существующий ключ узла из `identity.key` в указанном каталоге.
    pub fn get(dir: &Path) -> Result<Self, PeerlyError> {
        let identity: PathBuf = dir.join(IDENTITY_PATH);
        let content: Vec<u8> = fs::read(&identity).map_err(|source| FileSystem::Read {
            path: identity.clone(),
            source,
        })?;
        let keypair: Keypair =
            Keypair::from_protobuf_encoding(&content).map_err(|source| Crypto::DecodeIdentity {
                path: identity,
                source,
            })?;
        let peer_id: PeerId = PeerId::from_public_key(&keypair.public());

        Ok(Self { keypair, peer_id })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestDir;

    /// Проверяет создание и повторную загрузку одной и той же идентичности.
    #[test]
    fn creates_and_loads_same_identity() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let created = Identity::new(&dir.path)?;
        let loaded = Identity::get(&dir.path)?;

        assert_eq!(created.peer_id(), loaded.peer_id());
        Ok(())
    }

    /// Проверяет запрет молчаливой перезаписи существующего identity.key.
    #[test]
    fn refuses_to_overwrite_existing_identity() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        let first = Identity::new(&dir.path)?;

        let second = Identity::new(&dir.path);
        assert!(matches!(
            second,
            Err(PeerlyError::FileSystem(FileSystem::Write { ref source, .. }))
                if source.kind() == std::io::ErrorKind::AlreadyExists
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(dir.path.join(IDENTITY_PATH))?
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let loaded = Identity::get(&dir.path)?;
        assert_eq!(first.peer_id(), loaded.peer_id());
        Ok(())
    }

    /// Проверяет ошибку декодирования при повреждённом identity.key.
    #[test]
    fn rejects_corrupted_identity_file() -> Result<(), Box<dyn std::error::Error>> {
        let dir = TestDir::new()?;
        fs::write(dir.path.join(IDENTITY_PATH), b"not-a-valid-protobuf-key")?;

        let result = Identity::get(&dir.path);
        assert!(matches!(
            result,
            Err(PeerlyError::Crypto(Crypto::DecodeIdentity { .. }))
        ));
        Ok(())
    }
}
