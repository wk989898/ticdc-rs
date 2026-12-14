//! Bind authoritative PD keyspace metadata before deriving transport keys.
use super::*;

#[derive(Debug)]
pub(crate) struct LoadError {
    pub code: i32,
    pub message: String,
}
impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PD keyspace error {}: {}", self.code, self.message)
    }
}
impl std::error::Error for LoadError {}

impl Pd {
    pub(crate) fn codec(&self) -> crate::keyspace::Codec {
        self.keyspace_meta()
            .map_or_else(crate::keyspace::Codec::default, |meta| {
                crate::keyspace::Codec::txn(meta.id).expect("validated PD keyspace ID")
            })
    }

    pub(crate) fn keyspace_meta(&self) -> Option<&crate::keyspacepb::KeyspaceMeta> {
        self.keyspace.as_ref()
    }

    pub(super) async fn load_keyspace(&mut self, name: &str) -> Result<()> {
        let request = self
            .forward(crate::keyspacepb::LoadKeyspaceRequest {
                header: Some(pdpb::RequestHeader {
                    cluster_id: self.cluster_id,
                }),
                name: name.into(),
            })
            .await?;
        let response = self
            .keyspace_client
            .load_keyspace(request)
            .await?
            .into_inner();
        let header = response.header.context("missing PD keyspace header")?;
        ensure!(
            header.cluster_id == self.cluster_id,
            "PD keyspace cluster mismatch"
        );
        if let Some(error) = header.error {
            return Err(LoadError {
                code: error.r#type,
                message: error.message,
            }
            .into());
        }
        let meta = response.keyspace.context("missing PD keyspace metadata")?;
        ensure!(meta.name == name, "PD returned a different keyspace name");
        crate::keyspace::Codec::txn(meta.id)?;
        let channel = self.metadata_store.channel();
        let loader = super::visibility::Loader::new(
            self.cluster_id,
            &meta,
            self.gc_client.clone(),
            channel.clone(),
            self.tls.clone(),
        )?;
        let metadata_store =
            crate::metadata_visibility::Store::scoped(self.cluster_id, channel, &meta, loader);
        if self
            .keyspace_meta()
            .is_none_or(|old| old.id != meta.id || old.name != meta.name)
        {
            self.gc_cleaned.clear();
        }
        self.metadata_store = metadata_store;
        self.keyspace = Some(meta);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Identity {
    pub name: String,
    pub id: u32,
}
impl Pd {
    pub(super) fn keyspace_identity(&self) -> Option<Identity> {
        self.keyspace_meta().map(|meta| Identity {
            name: meta.name.clone(),
            id: meta.id,
        })
    }
}

impl Pd {
    pub(crate) async fn source_for_keyspace(&self, identity: Option<&Identity>) -> Result<Self> {
        let mut source = self.clone();
        match identity {
            Some(identity) => {
                source.load_keyspace(&identity.name).await?;
                ensure!(
                    source.keyspace_identity().as_ref() == Some(identity),
                    "event-service keyspace identity changed"
                );
                ensure!(
                    source.keyspace_meta().unwrap().state == 0,
                    "event-service keyspace is not enabled"
                );
            }
            None => ensure!(
                source.keyspace_meta().is_none(),
                "event-service keyspace identity is missing"
            ),
        }
        Ok(source)
    }
}

impl Pd {
    /// Bind only for retiring existing service points. A stopped keyspace must
    /// never be used for data reads or new GC protection.
    pub(crate) async fn source_for_gc_retirement(
        &self,
        identity: Option<&Identity>,
    ) -> Result<Option<Self>> {
        let Some(identity) = identity else {
            return self.source_for_keyspace(None).await.map(Some);
        };
        identity.validate()?;
        let mut source = self.clone();
        match source.load_keyspace(&identity.name).await {
            Ok(()) if source.keyspace_identity().as_ref() == Some(identity) => Ok(Some(source)),
            // Missing or rebound names have no safe cleanup target. Old
            // point IDs remain isolated and expire under their original TTL.
            Ok(()) => Ok(None),
            Err(error)
                if error
                    .downcast_ref::<LoadError>()
                    .is_some_and(|error| error.code == 9) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

impl Identity {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(!self.name.is_empty(), "empty persisted keyspace name");
        crate::keyspace::Codec::txn(self.id)?;
        Ok(())
    }
}
