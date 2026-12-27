//! One pair of wire projections per row, shared by dispatch and encoding.
use super::*;
use crate::cdcpb::event::Row;

#[derive(Default)]
pub(crate) struct WireBuffers {
    before: Vec<Value>,
    after: Vec<Value>,
}

#[derive(Clone, Copy)]
pub(crate) struct WireImages<'a> {
    pub before: Option<&'a [Value]>,
    pub after: Option<&'a [Value]>,
}

impl WireImages<'_> {
    pub fn routing_values(&self) -> Option<&[Value]> {
        self.after.or(self.before)
    }
}

impl WireBuffers {
    pub fn decode(&mut self, table: &Table, row: &Row) -> Result<WireImages<'_>> {
        self.before.clear();
        self.after.clear();
        ensure!(matches!(row.op_type, 1 | 2), "unknown row operation");
        let old = !row.old_value.is_empty();
        let new = row.op_type == 1;
        if old || new {
            let handle = table.handle(&row.key)?;
            if old {
                table.wire_into(&handle, &row.old_value, &mut self.before)?;
            }
            if new {
                table.wire_into(&handle, &row.value, &mut self.after)?;
            }
        }
        Ok(WireImages {
            before: old.then_some(self.before.as_slice()),
            after: new.then_some(self.after.as_slice()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuse_does_not_leak_old_images_or_change_partition_inputs() -> Result<()> {
        let (table, mut row) = super::super::bench::fixture(8, false)?;
        let old = table.wire_values(&row.key, &row.old_value)?;
        let new = table.wire_values(&row.key, &row.value)?;
        let mut buffers = WireBuffers::default();
        let images = buffers.decode(&table, &row)?;
        assert_eq!(images.before, Some(old.as_slice()));
        assert_eq!(images.routing_values(), Some(new.as_slice()));
        row.op_type = 2;
        let delete = buffers.decode(&table, &row)?;
        assert!(delete.after.is_none());
        assert_eq!(delete.routing_values(), Some(old.as_slice()));
        row.old_value.clear();
        assert!(buffers.decode(&table, &row)?.routing_values().is_none());
        row.op_type = 1;
        let insert = buffers.decode(&table, &row)?;
        assert!(insert.before.is_none());
        assert_eq!(insert.after, Some(new.as_slice()));
        Ok(())
    }
}
