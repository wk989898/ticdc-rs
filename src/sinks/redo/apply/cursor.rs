//! Offline replay has neither a coordinator nor a writable capture manifest.
//! Keep its cursor separate from the archive and from other restore targets.
use super::*;
use std::{fs, io::Write, path::PathBuf};

pub(super) struct Cursor {
    path: PathBuf,
    pub saved: u64,
    flushed: Instant,
}

impl Cursor {
    pub async fn open(location: &Location, meta: &Meta, target: uuid::Uuid) -> Result<Self> {
        let path = location.root.join(format!(".replay-{}-{target}", meta.id));
        tokio::fs::create_dir_all(&location.root).await?;
        let saved = match tokio::fs::read(&path).await {
            Ok(bytes) => serde_json::from_slice(&bytes).context("invalid offline redo cursor")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        Ok(Self {
            path,
            saved,
            flushed: Instant::now(),
        })
    }

    pub async fn persist(&mut self, ts: u64, force: bool) -> Result<()> {
        if ts <= self.saved || (!force && self.flushed.elapsed() < Duration::from_secs(1)) {
            return Ok(());
        }
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let tmp = path.with_extension(uuid::Uuid::new_v4().to_string());
            let mut file = archive::secure_file(&tmp)?;
            file.write_all(&serde_json::to_vec(&ts)?)?;
            file.sync_all()?;
            fs::rename(&tmp, &path)?;
            fs::File::open(path.parent().context("invalid cursor directory")?)?.sync_all()?;
            Ok(())
        })
        .await??;
        self.saved = ts;
        self.flushed = Instant::now();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real MySQL or TiDB"]
    async fn only_the_bound_target_can_resume_at_the_online_archive_checkpoint() -> Result<()> {
        let url = std::env::var("ADMISSION_TEST_TARGET")?;
        let mut meta = Meta::new(100, serde_json::json!({}))?;
        let (down, base, _) = connect_replay(&url, &meta, None, None, None, Some(100)).await?;
        assert_eq!(base, 100);
        down.close().await?;
        meta.resolved = 300;
        meta.checkpoint = 200;
        meta.retained_from = Some(199);
        let (mut down, resumed, _) = connect_replay(&url, &meta, None, None, None, None).await?;
        assert_eq!(resumed, 200);
        // A target with the same baseline but no online binding cannot safely
        // resume after the intervening records have been reclaimed.
        sqlx::query("DELETE FROM tidb_cdc.redo_targets WHERE id=?")
            .bind(&meta.id)
            .execute(&mut down)
            .await?;
        down.close().await?;
        let error = connect_replay(&url, &meta, None, None, None, None)
            .await
            .err()
            .context("unbound target skipped a missing prefix")?;
        assert!(error
            .to_string()
            .contains("outside the retained redo range"));
        Ok(())
    }
}
