//! Fresh metadata for one bounded span request. Each child keeps only its
//! own role and routing fences; no assignment survives this request as a cache.
use super::*;

impl Service {
    pub(super) async fn prepare_span_cohort(&self, headers: Vec<Header>) -> Result<Vec<Prepared>> {
        ensure!(
            !headers.is_empty() && headers.len() <= MAX_DDL_BATCH.max(MAX_PROGRESS_BATCH),
            "invalid span metadata cohort size"
        );
        let first = &headers[0];
        let catalog_bytes = serde_json::to_vec(&first.catalog)?;
        for header in &headers {
            ensure!(
                matches!(header.operation, Operation::Span { .. })
                    && header.feed == first.feed
                    && header.jobs == first.jobs
                    && (Arc::ptr_eq(&header.catalog.0, &first.catalog.0)
                        || serde_json::to_vec(&header.catalog)? == catalog_bytes),
                "mixed span metadata cohort"
            );
        }
        let tables = Arc::new(first.catalog.shared_tables()?);
        let jobs = Table::from_value(&first.jobs, "", "")?;
        let roles = headers
            .iter()
            .map(|header| lane_key(&header.feed, &header.operation))
            .collect::<Vec<_>>();
        ensure!(
            roles.iter().collect::<BTreeSet<_>>().len() == roles.len(),
            "duplicate span metadata role"
        );
        let records = self.registration.assignments(&roles).await?;
        let mut works = Vec::with_capacity(headers.len());
        let mut bindings = Vec::with_capacity(headers.len());
        for (header, record) in headers.iter().zip(records) {
            let (bytes, revision) = record.context("span assignment absent")?;
            ensure!(revision == header.revision, "span assignment changed");
            let work: Work = serde_json::from_slice(&bytes)?;
            self.validate_work(header, &work)?;
            bindings.push(self.bindings(header, &work, &tables)?);
            works.push(work);
        }
        let accepted = self
            .registration
            .assigned_many(
                &roles
                    .iter()
                    .zip(&works)
                    .zip(&headers)
                    .map(|((role, work), header)| {
                        (
                            role.clone(),
                            header.revision,
                            work.coordinator.clone(),
                            work.coordinator_epoch,
                        )
                    })
                    .collect::<Vec<_>>(),
            )
            .await?;
        let bound = Authority::bind_assignment_groups(
            &accepted.into_iter().zip(bindings).collect::<Vec<_>>(),
        )
        .await?;
        headers
            .into_iter()
            .zip(works)
            .zip(bound)
            .map(|((header, work), authority)| {
                self.prepare_bound(header, work, authority, tables.clone(), jobs.clone())
            })
            .collect()
    }
}
