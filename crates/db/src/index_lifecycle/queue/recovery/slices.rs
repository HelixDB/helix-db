//! The tenant keyspace, shared out among a load's walks.
//!
//! # Rule
//!
//! Each walk holds one slice of the tenant IDs, all of them the first walk's
//! to begin with. A walk claims tenants from the front of its slice, in
//! order. One whose slice is used up takes the upper half of the widest slice
//! left, by tenant ID, and stops once no slice can be halved.
//!
//! Tenant IDs are ULIDs, so tenants cluster by when they were created and
//! cuts fixed in advance would leave most walks idle. Halving needs no
//! knowledge of where they are. Every scan also proves the IDs before the
//! tenant it finds empty, and they leave every slice, so walks stop halving a
//! gap as soon as one scan has crossed it.
//!
//! ```text
//! tenants:      a b c d . . . . . . . . . . . .
//! walk 0 of 2: [a b c d . . . .)
//! walk 1 of 2:                 [. . . . . . . .)  empty: one scan
//! walk 1 of 2:         [. . . .)                  then half of walk 0's
//! ```
//!
//! # Exactly once
//!
//! The slices never overlap, and an ID leaves them only once a scan proved it
//! empty or the walk whose slice holds it claimed it. A walk's scan covers its
//! slice as it was when the scan began; another walk may take the slice's
//! upper half before the scan returns, so a tenant the scan finds there is
//! left to that walk ([`Slices::scanned`]), whose own scan finds it too.

use std::num::NonZeroUsize;
use std::ops::Range;

use bytes::Bytes;
use parking_lot::Mutex;

use crate::encoding::v2::keys::scope::{DataScope, TenantId, TENANT_KEY_PREFIX};

/// A run of tenant IDs, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Slice {
    first: u128,
    /// Never below `first`.
    last: u128,
}

impl Slice {
    const ALL: Self = Self {
        first: u128::MIN,
        last: u128::MAX,
    };

    /// Physical keys of the slice. The slices of a partition of the tenant
    /// IDs partition every key that opens a tenant envelope: one too short to
    /// hold an ID falls in the slice whose keys it sorts among, and the lone
    /// marker in the first, so a scan reads it and fails.
    pub(super) fn keys(self) -> Range<Bytes> {
        let prefix = |tenant: u128| {
            let mut prefix = Vec::new();
            DataScope::Tenant(TenantId::from_u128(tenant)).encode_key_prefix(&mut prefix);
            Bytes::from(prefix)
        };
        let start = match self.first {
            u128::MIN => Bytes::from_static(&[TENANT_KEY_PREFIX]),
            first => prefix(first),
        };
        let end = self
            .last
            .checked_add(1)
            .map_or(Bytes::from_static(DataScope::PHYSICAL_KEYS_END), prefix);
        start..end
    }
}

/// Each walk's slice: IDs that no scan proved empty and no walk claimed.
#[derive(Debug)]
pub(super) struct Slices(Mutex<Vec<Option<Slice>>>);

impl Slices {
    pub(super) fn new(walks: NonZeroUsize) -> Self {
        let mut slices = vec![None; walks.get()];
        slices[0] = Some(Slice::ALL);
        Self(Mutex::new(slices))
    }

    /// The IDs `walk` scans for its next tenant: its slice, or, when that is
    /// used up, the upper half of the widest slice left, which it takes.
    /// `None` once no slice can be halved; slices only shrink, so none ever
    /// can be again. Pass what the scan finds to [`Self::scanned`].
    pub(super) fn unclaimed(&self, walk: usize) -> Option<Slice> {
        let mut slices = self.0.lock();
        if slices[walk].is_none() {
            let widest = slices
                .iter_mut()
                .flatten()
                .max_by_key(|slice| slice.last - slice.first)
                .filter(|slice| slice.first < slice.last)?;
            let middle = widest.first + (widest.last - widest.first) / 2;
            let upper = Slice {
                first: middle + 1,
                last: widest.last,
            };
            widest.last = middle;
            slices[walk] = Some(upper);
        }
        slices[walk]
    }

    /// Records that `walk`'s scan of `scan`, from [`Self::unclaimed`], found
    /// `found` as its first tenant, or none. Returns the tenant if `walk` is
    /// to read it, and `None` if another walk has taken the part of the slice
    /// that holds it.
    pub(super) fn scanned(
        &self,
        walk: usize,
        scan: Slice,
        found: Option<TenantId>,
    ) -> Option<TenantId> {
        assert!(
            found.is_none_or(|tenant| (scan.first..=scan.last).contains(&tenant.as_u128())),
            "a scan finds tenants of its own slice only"
        );
        let mut slices = self.0.lock();
        // Whatever part of `scan` a slice still holds, it was cut from it.
        for held in slices.iter_mut() {
            *held = held.and_then(|slice| match found {
                _ if !(scan.first..=scan.last).contains(&slice.first) => Some(slice),
                None => None,
                Some(tenant) if slice.last < tenant.as_u128() => None,
                Some(tenant) => Some(Slice {
                    first: slice.first.max(tenant.as_u128()),
                    ..slice
                }),
            });
        }
        let tenant = found?;
        let slice = slices[walk].filter(|slice| slice.first == tenant.as_u128())?;
        slices[walk] = (slice.first < slice.last).then(|| Slice {
            first: slice.first + 1,
            ..slice
        });
        Some(tenant)
    }
}

#[cfg(test)]
mod tests;
