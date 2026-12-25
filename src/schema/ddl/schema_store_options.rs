//! Native schema-job admission options, applied before a job reaches the catalog.
use anyhow::{ensure, Context, Result};
use std::sync::OnceLock;

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Spec {
    pub enable_gc: bool,
    pub ignore_ddl_commit_ts: Vec<u64>,
}

static CONFIG: OnceLock<Spec> = OnceLock::new();

impl Spec {
    pub(crate) fn apply_toml(&mut self, item: &toml_edit::Item) -> Result<()> {
        for (name, value) in item
            .as_table_like()
            .context("debug.schema-store must be a table")?
            .iter()
        {
            let path = format!("debug.schema-store.{name}");
            match name.to_ascii_lowercase().as_str() {
                "enable-gc" => {
                    self.enable_gc = value
                        .as_bool()
                        .with_context(|| format!("{path} must be a boolean"))?
                }
                "ignore-ddl-commit-ts" => {
                    // The reference TOML decoder parses signed int64 and then
                    // converts to uint64, including negative values.
                    self.ignore_ddl_commit_ts = value
                        .as_array()
                        .with_context(|| format!("{path} must be an array"))?
                        .iter()
                        .map(|ts| {
                            ts.as_integer()
                                .map(|ts| ts as u64)
                                .with_context(|| format!("{path} entries must be integers"))
                        })
                        .collect::<Result<Vec<_>>>()?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(crate) fn install(self) -> Result<()> {
        ensure!(!self.enable_gc, "debug.schema-store.enable-gc requires local historical schema snapshot retirement, which is not implemented in Rust");
        if let Err(value) = CONFIG.set(self) {
            ensure!(
                CONFIG.get() == Some(&value),
                "capture schema-store configuration is already initialized"
            );
        }
        Ok(())
    }

    pub(crate) fn ignores(&self, commit_ts: u64) -> bool {
        self.ignore_ddl_commit_ts.contains(&commit_ts)
    }
}

pub(super) fn configured() -> &'static Spec {
    static DEFAULT: OnceLock<Spec> = OnceLock::new();
    CONFIG
        .get()
        .unwrap_or_else(|| DEFAULT.get_or_init(Spec::default))
}
