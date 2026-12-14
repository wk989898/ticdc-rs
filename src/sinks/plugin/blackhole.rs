use super::{Binding, ManagedSink, Plugin, Route, Spec};
use crate::{
    blackhole, filter,
    worker::{Config, Control},
};
use anyhow::{ensure, Result};
use async_trait::async_trait;
use serde_json::Value;

pub(super) struct Blackhole;

#[async_trait]
impl Plugin for Blackhole {
    fn name(&self) -> &'static str {
        "blackhole"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["blackhole"]
    }

    fn bind(&self, _uri: &str, routes: Vec<Route>, _replica: Option<&Value>) -> Result<Binding> {
        ensure!(routes.is_empty(), "blackhole has no broker routes");
        Ok(Binding::External(Spec::Blackhole(blackhole::Spec {
            blackhole: true,
        })))
    }

    async fn open_managed(
        &self,
        config: Config,
        filter: filter::Spec,
        feed: String,
    ) -> Result<Box<dyn ManagedSink>> {
        Ok(Box::new(
            blackhole::Engine::open(config, filter, feed).await?,
        ))
    }
}

#[async_trait]
impl ManagedSink for blackhole::Engine {
    async fn run(self: Box<Self>, control: Control) -> Result<()> {
        Box::pin((*self).run(control)).await
    }
}
