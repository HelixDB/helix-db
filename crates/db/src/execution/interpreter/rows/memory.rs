//! Row-buffer ownership layered over the common request resource budget.
use super::{projection, resource, Limits, Result};
pub(super) use crate::query_resources::{Budget, Reservation};
use helix_planner::relational as r;
use helix_planner::relational::detail;

/// A relation and its admission reservation are moved together. Consumers may
/// mutate rows after admitting additional payload, and call `refresh` to release
/// a conservative bound once construction has finished.
pub(super) struct Rows {
    pub data: Vec<super::r::Row>,
    reservation: Reservation,
}
impl Rows {
    /// Borrow batches without copying rows. The parent relation retains its
    /// reservation for the entire lifetime of every returned view.
    pub fn batches(&self, count: usize) -> impl Iterator<Item = Batch<'_>> {
        self.data
            .chunks(count)
            .map(|rows| Batch(BatchStorage::Borrowed(rows)))
    }

    /// Transfer a complete construction reservation to its final row owner.
    /// Both payload and vector capacity must already fit the incoming bound;
    /// this constructor can release admission but cannot acquire more of it.
    pub fn from_admitted(data: Vec<super::r::Row>, mut reservation: Reservation) -> Self {
        reservation.shrink_to(
            rows_bytes(&data).saturating_add(
                data.capacity()
                    .saturating_sub(data.len())
                    .saturating_mul(size_of::<super::r::Row>()),
            ),
        );
        Self { data, reservation }
    }
    pub fn new(data: Vec<super::r::Row>, budget: &Budget) -> Result<Self> {
        let mut rows = Self {
            data,
            reservation: budget.reserve(0)?,
        };
        rows.refresh()?;
        Ok(rows)
    }
    /// Discard consumed row payloads while preserving candidate indices. A
    /// continuation must never read these positions again. Visiting only newly
    /// consumed rows avoids repeatedly recounting wide remaining parent batches.
    pub fn release_rows(&mut self, range: std::ops::Range<usize>) {
        let bytes = self.data[range]
            .iter_mut()
            .map(std::mem::take)
            .fold(0_usize, |bytes, row| {
                bytes
                    .checked_add(row_bytes(&row) - size_of::<super::r::Row>())
                    .expect("admitted row payload fits its reservation")
            });
        self.reservation.release(bytes);
    }
    pub fn refresh(&mut self) -> Result<()> {
        self.admit_payload(0)
    }
    /// Admit additional nested payload without reallocating the relation. The
    /// caller must keep all construction within this bound until `refresh`.
    pub fn admit_payload(&mut self, additional: usize) -> Result<()> {
        self.reservation
            .resize(
                rows_bytes(&self.data)
                    .saturating_add(additional)
                    .saturating_add(
                        self.data
                            .capacity()
                            .saturating_sub(self.data.len())
                            .saturating_mul(size_of::<super::r::Row>()),
                    ),
            )
            .map_err(Into::into)
    }
}
impl std::ops::Deref for Rows {
    type Target = Vec<super::r::Row>;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}
impl std::ops::DerefMut for Rows {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.data
    }
}

/// A batch can only be built from an admitted owner or a view borrowed from
/// that owner. A bare Vec or slice cannot manufacture an admitted batch.
pub(super) struct Batch<'a>(BatchStorage<'a>);
enum BatchStorage<'a> {
    Owned(Rows),
    Borrowed(&'a [super::r::Row]),
}
impl From<Rows> for Batch<'_> {
    fn from(rows: Rows) -> Self {
        Self(BatchStorage::Owned(rows))
    }
}
impl AsRef<[super::r::Row]> for Batch<'_> {
    fn as_ref(&self) -> &[super::r::Row] {
        match &self.0 {
            BatchStorage::Owned(rows) => &rows.data,
            BatchStorage::Borrowed(rows) => rows,
        }
    }
}

pub(super) struct IntoRows {
    iter: std::vec::IntoIter<super::r::Row>,
    _reservation: Reservation,
}
impl IntoRows {
    /// Borrow the remaining admitted input for property hydration before moving
    /// individual rows into an expansion cursor.
    pub fn as_slice(&self) -> &[super::r::Row] {
        self.iter.as_slice()
    }
}
impl Iterator for IntoRows {
    type Item = super::r::Row;
    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.iter.size_hint()
    }
}
impl IntoIterator for Rows {
    type Item = super::r::Row;
    type IntoIter = IntoRows;
    fn into_iter(self) -> IntoRows {
        IntoRows {
            iter: self.data.into_iter(),
            _reservation: self.reservation,
        }
    }
}
impl<'a> IntoIterator for &'a Rows {
    type Item = &'a super::r::Row;
    type IntoIter = std::slice::Iter<'a, super::r::Row>;
    fn into_iter(self) -> Self::IntoIter {
        self.data.iter()
    }
}
impl<'a> IntoIterator for &'a mut Rows {
    type Item = &'a mut super::r::Row;
    type IntoIter = std::slice::IterMut<'a, super::r::Row>;
    fn into_iter(self) -> Self::IntoIter {
        self.data.iter_mut()
    }
}

pub(super) fn row_bytes(row: &r::Row) -> usize {
    row.iter().fold(
        size_of::<r::Row>().saturating_add(
            row.capacity()
                .saturating_sub(row.len())
                .saturating_mul(size_of::<r::Value>()),
        ),
        |bytes, value| bytes.saturating_add(value.allocated_bytes()),
    )
}
pub(super) fn rows_bytes(rows: &[r::Row]) -> usize {
    rows.iter()
        .fold(0_usize, |bytes, row| bytes.saturating_add(row_bytes(row)))
}
pub(super) fn check_memory(rows: &[r::Row], limits: Limits) -> Result<()> {
    if rows_bytes(rows) > limits.memory_bytes {
        Err(resource(
            detail::MEMORY_LIMIT,
            "query exceeds its memory budget",
        ))
    } else {
        Ok(())
    }
}

/// Account owned row payloads at insertion, including nested containers. The
/// admission check precedes Vec growth; counters never wrap on hostile sizes.
pub(super) struct RowBuffer {
    rows: Rows,
    bytes: usize,
}
impl RowBuffer {
    pub(super) fn new(budget: &Budget) -> Result<Self> {
        Ok(Self {
            rows: Rows::new(Vec::new(), budget)?,
            bytes: 0,
        })
    }
    pub(super) fn len(&self) -> usize {
        self.rows.len()
    }
    pub(super) fn finish(self) -> Rows {
        self.rows
    }
    /// Admit the destination and owned payload before a caller copies input.
    /// The builder must not exceed its conservative allocation bound.
    pub(super) fn push_with(
        &mut self,
        row_bound: usize,
        build: impl FnOnce() -> r::Row,
    ) -> Result<()> {
        let bytes = self.bytes.saturating_add(row_bound);
        // Reserve a known geometric capacity before allocation; growing by one
        // would make wide scans quadratic in copied row headers.
        let capacity = if self.rows.len() == self.rows.capacity() {
            self.rows.capacity().saturating_mul(2).max(4)
        } else {
            self.rows.capacity()
        };
        let spare = capacity
            .saturating_sub(self.rows.len() + 1)
            .saturating_mul(size_of::<r::Row>());
        self.rows.reservation.resize(bytes.saturating_add(spare))?;
        if capacity > self.rows.capacity() {
            let additional = capacity - self.rows.len();
            self.rows
                .data
                .try_reserve_exact(additional)
                .map_err(|_| resource(detail::MEMORY_LIMIT, "row allocation failed"))?;
        }
        let row = build();
        assert!(
            row_bytes(&row) <= row_bound,
            "row builder exceeded its admitted bound"
        );
        self.rows.data.push(row);
        self.bytes = bytes;
        Ok(())
    }
    /// Move a row whose payload and final row slot already have an ownership
    /// reservation. Vector growth is still admitted by the common insertion
    /// path; moved values are never briefly charged by both owners.
    pub(super) fn push_admitted(&mut self, row: r::Row, mut memory: Reservation) -> Result<()> {
        let bytes = row_bytes(&row);
        memory.shrink_to(bytes);
        self.rows.reservation.absorb(memory);
        self.push_with(bytes, || row)
    }

    /// Install simultaneous projection values after admitting both vector slot
    /// allocations. Only incoming values needed by later ordering/predicates
    /// are copied; overwritten and out-of-scope payloads remain in the source.
    pub(super) fn push_projection(
        &mut self,
        input: &[r::Value],
        items: &r::ProjectionProgram,
        values: Vec<r::Value>,
        inputs: &projection::ProjectionInputs,
        budget: &Budget,
    ) -> Result<()> {
        assert_eq!(items.len(), values.len(), "complete projection evaluation");
        let _values_slots =
            budget.reserve(values.capacity().saturating_mul(size_of::<r::Value>()))?;
        let kept = |index| inputs.keeps(index) && !items.outputs().contains(&r::Slot(index as u32));
        let bytes = input
            .iter()
            .enumerate()
            .filter(|(index, _)| kept(*index))
            .map(|(_, value)| value)
            .chain(values.iter())
            .fold(
                size_of::<r::Row>()
                    .saturating_add(input.len().saturating_mul(size_of::<r::Value>())),
                |bytes, value| {
                    bytes.saturating_add(
                        value
                            .allocated_bytes()
                            .saturating_sub(size_of::<r::Value>()),
                    )
                },
            );
        self.push_with(bytes, || {
            let mut row = vec![r::Value::Null; input.len()];
            for (index, value) in input.iter().enumerate().filter(|(index, _)| kept(*index)) {
                row[index] = value.clone();
            }
            for (item, value) in items.iter().zip(values) {
                row[item.slot.0 as usize] = value;
            }
            row
        })
    }

    /// Copy a row while replacing one binding, without cloning the old value
    /// that is being overwritten. Shared by UNWIND, scans, and joins.
    pub(super) fn push_replacing(
        &mut self,
        input: &r::Row,
        slot: r::Slot,
        value: r::Value,
    ) -> Result<()> {
        let slot = slot.0 as usize;
        assert!(slot < input.len(), "validated row destination");
        let bytes =
            input
                .iter()
                .enumerate()
                .fold(size_of::<r::Row>(), |bytes, (index, original)| {
                    bytes.saturating_add(if index == slot {
                        value.allocated_bytes()
                    } else {
                        original.allocated_bytes()
                    })
                });
        self.push_with(bytes, || {
            let mut row = Vec::with_capacity(input.len());
            row.extend(input[..slot].iter().cloned());
            row.push(value);
            row.extend(input[slot + 1..].iter().cloned());
            row
        })
    }
}
pub(super) fn push_row(rows: &mut RowBuffer, row: r::Row) -> Result<()> {
    rows.push_with(row_bytes(&row), || row)
}
