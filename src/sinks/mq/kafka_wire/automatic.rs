//! Native Sarama version detection; automatic mode remains automatic in bindings.
use super::*;
use rand::seq::SliceRandom;

pub(super) struct Selection {
    pub(super) version: Version,
    pub(super) fallback: bool,
}

impl Version {
    fn detected(maximum: i16) -> Self {
        for (minimum, version) in [
            (10, [2, 8, 0, 0]),
            (9, [2, 4, 0, 0]),
            (8, [2, 3, 0, 0]),
            (7, [2, 1, 0, 0]),
            (6, [2, 0, 0, 0]),
            (5, [1, 0, 0, 0]),
            (3, [0, 11, 0, 0]),
            (2, [0, 10, 1, 0]),
            (1, [0, 10, 0, 0]),
            (0, [0, 8, 2, 0]),
        ] {
            if maximum >= minimum {
                return Self(version);
            }
        }
        Self([2, 0, 0, 0])
    }
}

impl Client {
    pub(super) async fn selected_version(&self) -> Version {
        if let Some(version) = self.version {
            return version;
        }
        self.detected.get_or_init(|| async {
            let mut addresses = self.seeds.clone();
            addresses.shuffle(&mut rand::rng());
            for address in addresses {
                match self.api_versions(&address).await {
                    Ok(versions) => {
                        if let Some(maximum) = versions.native_max {
                            let version = Version::detected(maximum);
                            log::info!("Kafka automatic version {:?}: metadata={} produce={} create-topics={}",version.0,version.metadata(),version.produce(),version.create());
                            return Selection { version, fallback: false };
                        }
                        log::warn!("Kafka automatic version response has fewer than four API entries");
                    }
                    Err(error) => log::warn!("Kafka automatic version detection failed: {error:#}"),
                }
            }
            log::warn!("Kafka automatic version detection exhausted brokers; using native 2.0.0 fallback");
            Selection { version: Version([2, 0, 0, 0]), fallback: true }
        }).await.version
    }
}

#[cfg(test)]
#[path = "automatic/tests.rs"]
mod tests;
