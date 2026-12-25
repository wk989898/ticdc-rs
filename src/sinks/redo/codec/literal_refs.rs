//! Deduplicate only SQL hex literals that exactly equal their native bytes.
use super::*;

const MIN_LITERAL_BYTES: usize = 1024;
#[cfg(test)]
thread_local! {
    static RESTORED_LITERAL_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
pub(super) fn restored_literal_bytes() -> usize {
    RESTORED_LITERAL_BYTES.with(|bytes| bytes.replace(0))
}

pub(super) fn compact(table: &Table, native: &M, ext: &mut Extension) -> Result<()> {
    let Some(values) = ext.values.as_mut() else {
        return Ok(());
    };
    if !values.iter().any(|value| value.len() >= MIN_LITERAL_BYTES) {
        return Ok(());
    }
    ensure!(
        values.len() == table.columns.len(),
        "compact redo literal count differs from schema"
    );
    let columns = native.get("columns").array()?;
    let visible = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, col)| !col.virtual_generated());
    let mut refs = Vec::new();
    for (native_index, (index, col)) in visible.enumerate() {
        if !matches!(col.tp, 15 | 249..=254) || values[index].len() < MIN_LITERAL_BYTES {
            continue;
        }
        let value = columns
            .get(native_index)
            .context("compact redo native column is absent")?;
        let M::Binary(bytes) = value.get("column") else {
            continue;
        };
        // Exact equality is the proof: unsupported SQL representations stay explicit.
        if values[index] == crate::codec::hex_literal(bytes) {
            values[index].clear();
            refs.push(index);
        }
    }
    if !refs.is_empty() {
        ext.literal_refs_v1 = Some(refs);
    }
    Ok(())
}

pub(super) fn validate<'a>(record: &'a Record, ext: &Extension) -> Result<Vec<(usize, &'a [u8])>> {
    let Some(refs) = ext.literal_refs_v1.as_ref() else {
        return Ok(Vec::new());
    };
    ensure!(
        record.kind()? == 1 && !refs.is_empty(),
        "compact redo references require a row"
    );
    let schema = ext
        .schema
        .as_ref()
        .context("compact redo references have no schema")?;
    let table = Table::from_value(schema, "", "")?;
    let values = ext
        .values
        .as_ref()
        .context("compact redo references have no literal slots")?;
    ensure!(
        values.len() == table.columns.len(),
        "compact redo literal count differs from schema"
    );
    let native = record.value.get("row");
    let columns = native.get("columns").array()?;
    let descriptions = native.get("row").get("columns").array()?;
    let mut positions = vec![None; table.columns.len()];
    let mut visible = 0;
    for (index, col) in table.columns.iter().enumerate() {
        if !col.virtual_generated() {
            positions[index] = Some(visible);
            visible += 1;
        }
    }
    ensure!(
        columns.len() == visible && descriptions.len() == visible,
        "compact redo native column count differs from schema"
    );
    ensure!(
        refs.len() <= visible,
        "compact redo reference count exceeds schema"
    );
    let mut previous = None;
    let mut validated = Vec::with_capacity(refs.len());
    for &index in refs {
        ensure!(
            previous.is_none_or(|old| index > old),
            "compact redo references are repeated or unordered"
        );
        previous = Some(index);
        let native_index = positions
            .get(index)
            .copied()
            .flatten()
            .context("compact redo reference is outside visible schema")?;
        ensure!(
            values[index].is_empty(),
            "compact redo referenced literal is not empty"
        );
        let col = &table.columns[index];
        ensure!(
            matches!(col.tp, 15 | 249..=254),
            "compact redo reference is not a binary/string column"
        );
        let descriptor = &descriptions[native_index];
        let metadata = col.metadata();
        ensure!(
            descriptor.get("name").text()? == col.name
                && descriptor.get("type").uint()? == col.tp
                && descriptor.get("charset").text()?
                    == metadata["type"]["Charset"].as_str().unwrap_or("binary")
                && descriptor.get("collation").text()?
                    == metadata["type"]["Collate"].as_str().unwrap_or("binary"),
            "compact redo native column differs from schema"
        );
        let column = &columns[native_index];
        ensure!(
            column.get("flag").uint()? == flags(&table, index),
            "compact redo native column flags differ from schema"
        );
        let M::Binary(bytes) = column.get("column") else {
            anyhow::bail!("compact redo referenced value is not binary");
        };
        validated.push((index, bytes.as_slice()));
    }
    Ok(validated)
}

pub(super) fn restore(record: &Record, ext: &mut Extension) -> Result<()> {
    if ext.literal_refs_v1.is_none() {
        return Ok(());
    }
    // Check every binding before allocating SQL literal payloads. Metadata
    // callers use the same validation without ever rendering these values.
    let validated = validate(record, ext)?;
    let values = ext.values.as_mut().unwrap();
    for (index, bytes) in validated {
        #[cfg(test)]
        RESTORED_LITERAL_BYTES.with(|count| count.set(count.get() + bytes.len() * 2 + 3));
        values[index] = crate::codec::hex_literal(bytes);
    }
    ext.literal_refs_v1 = None;
    Ok(())
}
