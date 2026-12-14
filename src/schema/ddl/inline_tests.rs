impl Ddl {
#[cfg(test)]
    pub fn parse(row: &Row, jobs: &Table, table: &Table) -> Result<Option<Self>> {
        let Some(job) = read_job(row, jobs)? else {
            return Ok(None);
        };
        Self::parse_job(job, row.commit_ts, table)
    }
}
