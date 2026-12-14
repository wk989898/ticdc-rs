//! Control connections are independent of the DML/preparation slots. A DDL
//! operation uses one lease for admission, job metadata and execution; status
//! recovery discards an unread socket before borrowing its replacement.
use crate::{
    presence::Authority,
    sql_pool::{Lease, Pool},
};
use anyhow::{ensure, Result};
use sqlx::MySqlConnection;
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};

pub(crate) async fn open(uri: &str) -> Result<Arc<Pool>> {
    let single = crate::failpoints::active(
        "ticdc-rs/sql/MySQLSinkForceSingleConnection",
    )
    .await;
    let pool = Pool::new(uri, if single { 1 } else { 4 }, 1)?;
    // Native CreateMysqlDBConn validates both independent pools with a ping.
    pool.take().await?.release().await?;
    log::info!("SQL control pool initialized capacity={}", pool.capacity());
    Ok(pool)
}

pub(crate) struct Session {
    connection: Option<Lease>,
    gate: Option<crate::presence::Admission>,
    pool: Arc<Pool>,
    authority: Option<Authority>,
    feed: String,
    roles: Vec<String>,
}
impl Deref for Session {
    type Target = MySqlConnection;
    fn deref(&self) -> &Self::Target {
        self.connection.as_ref().unwrap()
    }
}
impl DerefMut for Session {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection.as_mut().unwrap()
    }
}
impl Session {
    pub async fn open(
        pool: Arc<Pool>,
        authority: Option<&Authority>,
        feed: &str,
        role: String,
    ) -> Result<Self> {
        Self::open_many(pool, authority, feed, vec![role]).await
    }
    pub async fn open_many(
        pool: Arc<Pool>,
        authority: Option<&Authority>,
        feed: &str,
        mut roles: Vec<String>,
    ) -> Result<Self> {
        ensure!(
            !roles.is_empty() && roles.len() <= 8,
            "invalid control role cohort"
        );
        roles.sort();
        ensure!(
            roles.windows(2).all(|pair| pair[0] != pair[1]),
            "duplicate control role"
        );
        let mut connection = pool.take().await?;
        // Control admission includes the etcd lease checks. Keep that nested
        // future on the heap when a DDL observer opens a separate SQL role.
        let gate = Box::pin(crate::sql_session::claim_control(
            &mut connection,
            authority,
            feed,
            &roles,
        ))
        .await?;
        Ok(Self {
            connection: Some(connection),
            gate,
            pool,
            authority: authority.cloned(),
            feed: feed.into(),
            roles,
        })
    }
    pub async fn release_gate(&mut self) -> Result<()> {
        crate::sql_session::release_ddl_gate(
            self.connection.as_mut().unwrap(),
            &self.feed,
            &mut self.gate,
        )
        .await
    }
    /// A recovery decision must still own its admission. A status-only
    /// connection has released that gate and cannot resubmit SQL.
    pub(crate) async fn check_admission(&self) -> Result<()> {
        if let Some(gate) = &self.gate {
            gate.authority.check().await?;
        } else {
            ensure!(self.authority.is_none(), "DDL admission is no longer held");
        }
        Ok(())
    }
    pub(crate) async fn check_managed_admission(&self) -> Result<()> {
        ensure!(self.gate.is_some(), "managed DDL admission is no longer held");
        self.check_admission().await
    }
    /// Observe the native job on a separate lease while its SQL command waits.
    /// Single-slot pools keep waiting on the original command.
    pub(crate) fn status_observer(
        &self,
    ) -> Option<impl std::future::Future<Output = Result<Self>> + Send + 'static> {
        if self.roles.len() != 1 || self.pool.capacity() < 2 {
            return None;
        }
        let authority = self.authority.clone()?;
        let pool = self.pool.clone();
        let feed = self.feed.clone();
        let role = format!("{}/status", self.roles[0]);
        Some(async move {
            let mut status = Self::open(pool, Some(&authority), &feed, role).await?;
            status.release_gate().await?;
            Ok(status)
        })
    }

    pub(crate) async fn adopt_status(&mut self, status: Self) -> Result<()> {
        ensure!(
            self.gate.is_none()
                && status.gate.is_none()
                && self.roles.len() == 1
                && status.roles.len() == 1
                && status.roles[0] == format!("{}/status", self.roles[0])
                && self.feed == status.feed
                && Arc::ptr_eq(&self.pool, &status.pool),
            "invalid SQL command status replacement"
        );
        self.connection.take().unwrap().close_hard().await?;
        *self = status;
        Ok(())
    }

    pub async fn reconnect_status(&mut self) -> Result<()> {
        ensure!(
            self.roles.len() == 1,
            "status reconnect requires one control role"
        );
        self.release_gate().await?;
        self.connection.take().unwrap().close_hard().await?;
        // The old TiDB job can still hold its witness after the client socket
        // closes. A separate role observes it without killing an accepted job.
        *self = Self::open(
            self.pool.clone(),
            self.authority.as_ref(),
            &self.feed,
            format!("{}/status", self.roles[0]),
        )
        .await?;
        self.release_gate().await
    }
    pub async fn finish(mut self) -> Result<()> {
        if self.authority.is_some() {
            crate::sql_session::release_control(
                self.connection.as_mut().unwrap(),
                &self.feed,
                &self.roles,
                &mut self.gate,
            )
            .await?;
        }
        self.release_gate().await?;
        self.connection.take().unwrap().release().await?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "test.rs"]
mod tests;
