//! The kernel is an explicit build feature, matching native kernel build tags.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    #[default]
    Classic,
    Nextgen,
}
impl Kind {
    pub(crate) fn compiled() -> Self {
        if cfg!(feature = "nextgen") {
            Self::Nextgen
        } else {
            Self::Classic
        }
    }
    pub(crate) fn classic(&self) -> bool {
        *self == Self::Classic
    }
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Classic => "Classic",
            Self::Nextgen => "Next Generation",
        }
    }
}
