#[cfg(test)]
pub(super) fn key(cluster: &str, id: &str) -> Vec<u8> {
    keyspace_key(cluster, "default", id)
}
