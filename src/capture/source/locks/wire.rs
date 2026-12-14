//! Normalize represented lock-response keys before resolver decisions.
use crate::{keyspace::Codec, kvrpcpb as kv};
use anyhow::Result;

pub(super) fn decode_lock(scope: Codec, info: &mut kv::LockInfo) -> Result<()> {
    info.key = scope.decode_key(&info.key)?.to_vec();
    info.primary_lock = scope.decode_key(&info.primary_lock)?.to_vec();
    for key in &mut info.secondaries {
        *key = scope.decode_key(key)?.to_vec();
    }
    for info in &mut info.shared_lock_infos {
        decode_lock(scope, info)?;
    }
    Ok(())
}

pub(super) fn decode_key_error(scope: Codec, error: &mut kv::KeyError) -> Result<()> {
    if let Some(info) = error.locked.as_mut() {
        decode_lock(scope, info)?;
    }
    if let Some(missing) = error.txn_not_found.as_mut() {
        missing.primary_key = scope.decode_key(&missing.primary_key)?.to_vec();
    }
    if let Some(info) = error
        .primary_mismatch
        .as_mut()
        .and_then(|m| m.lock_info.as_mut())
    {
        decode_lock(scope, info)?;
    }
    Ok(())
}

pub(super) fn decode_error(scope: Codec, error: &mut Option<kv::KeyError>) -> Result<()> {
    if let Some(error) = error.as_mut() {
        decode_key_error(scope, error)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "wire/tests.rs"]
mod tests;
