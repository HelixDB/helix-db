//! Every tenant is claimed once, whatever order the walks' scans return in.

use std::collections::BTreeSet;

use super::*;

const fn slice(first: u128, last: u128) -> Slice {
    Slice { first, last }
}

fn slices(walks: usize) -> Slices {
    Slices::new(NonZeroUsize::new(walks).unwrap())
}

fn id(tenant: u128) -> TenantId {
    TenantId::from_u128(tenant)
}

/// The first key of `tenant`, with one byte after its envelope.
fn row(tenant: u128) -> Bytes {
    let mut key = Vec::new();
    DataScope::Tenant(id(tenant)).encode_key_prefix(&mut key);
    key.push(0x01);
    Bytes::from(key)
}

#[test]
fn a_slice_covers_its_tenants_and_the_malformed_envelopes_among_them() {
    let all = Slice::ALL.keys();
    assert_eq!(all.start, Bytes::from_static(&[TENANT_KEY_PREFIX]));
    assert_eq!(all.end, Bytes::from_static(&[TENANT_KEY_PREFIX + 1]));

    let middle = 0x80_u128 << 120;
    let lower = slice(0, middle - 1).keys();
    let upper = slice(middle, u128::MAX).keys();
    assert_eq!(lower.end, upper.start, "adjacent slices leave no gap");
    // The lone marker, an envelope one byte short of tenant zero's, and one
    // that sorts right before the upper slice's first tenant.
    for malformed in [
        vec![TENANT_KEY_PREFIX],
        [vec![TENANT_KEY_PREFIX], vec![0x00; 15]].concat(),
        vec![TENANT_KEY_PREFIX, 0x80],
    ] {
        assert!(lower.contains(&Bytes::from(malformed)));
    }
    assert!(upper.contains(&Bytes::from(vec![TENANT_KEY_PREFIX, 0x81])));

    for tenant in [0, 7, middle - 1, middle, u128::MAX] {
        let one = slice(tenant, tenant).keys();
        assert!(one.contains(&row(tenant)), "{tenant:#x}");
        assert!(tenant == 0 || !one.contains(&row(tenant - 1)));
        assert!(tenant == u128::MAX || !one.contains(&row(tenant + 1)));
    }
}

#[test]
fn an_idle_walk_takes_the_upper_half_of_the_widest_slice() {
    let slices = slices(3);
    let half = u128::MAX / 2;
    assert_eq!(slices.unclaimed(0), Some(slice(0, u128::MAX)));
    assert_eq!(slices.unclaimed(1), Some(slice(half + 1, u128::MAX)));
    // Both are 2^127 wide; either half may be cut, and nothing is lost.
    let third = slices.unclaimed(2).unwrap();
    assert!([
        slice(half / 2 + 1, half),
        slice(half + 1 + half / 2 + 1, u128::MAX)
    ]
    .contains(&third));
    // A walk with a slice keeps it.
    assert_eq!(slices.unclaimed(2), Some(third));
}

#[test]
fn a_tenant_found_past_a_slice_cut_meanwhile_is_left_to_the_walk_that_took_it() {
    let slices = slices(3);
    let whole = slices.unclaimed(0).unwrap();
    // Walk 0 scans everything; walk 1 takes the upper half before it returns.
    let upper = slices.unclaimed(1).unwrap();
    let tenant = u128::MAX - 4;
    assert_eq!(slices.scanned(0, whole, Some(id(tenant))), None);
    // Walk 0 proved every ID before the tenant empty, walk 1's too, so four
    // IDs besides the tenant are left to share.
    assert_eq!(
        slices.unclaimed(2),
        Some(slice(u128::MAX - 1, u128::MAX)),
        "the upper half of the five IDs left"
    );
    assert_eq!(slices.scanned(1, upper, Some(id(tenant))), Some(id(tenant)));
    assert_eq!(
        slices.unclaimed(1),
        Some(slice(u128::MAX - 3, u128::MAX - 2))
    );
}

#[test]
fn a_scan_that_finds_nothing_empties_every_slice_cut_from_it() {
    let slices = slices(3);
    let whole = slices.unclaimed(0).unwrap();
    let upper = slices.unclaimed(1).unwrap();
    assert_eq!(slices.scanned(0, whole, None), None);
    for walk in 0..3 {
        assert_eq!(slices.unclaimed(walk), None);
    }
    // Walk 1's scan was in flight; it has nothing left to record.
    assert_eq!(slices.scanned(1, upper, None), None);
}

#[test]
fn a_scan_changes_no_slice_outside_it() {
    let slices = slices(2);
    let whole = slices.unclaimed(0).unwrap();
    let upper = slices.unclaimed(1).unwrap();
    assert_eq!(slices.scanned(0, whole, Some(id(0))), Some(id(0)));
    let lower = slices.unclaimed(0).unwrap();
    assert_eq!(lower, slice(1, upper.first - 1));
    assert_eq!(slices.scanned(0, lower, None), None);
    assert_eq!(slices.unclaimed(1), Some(upper));
}

#[test]
fn the_last_tenant_id_ends_its_slice() {
    let slices = slices(1);
    let whole = slices.unclaimed(0).unwrap();
    let before = id(u128::MAX - 1);
    assert_eq!(slices.scanned(0, whole, Some(before)), Some(before));
    let last = slices.unclaimed(0).unwrap();
    assert_eq!(last, slice(u128::MAX, u128::MAX));
    let tenant = id(u128::MAX);
    assert_eq!(slices.scanned(0, last, Some(tenant)), Some(tenant));
    assert_eq!(slices.unclaimed(0), None);
}

#[test]
fn a_single_id_is_never_cut() {
    let slices = slices(2);
    let whole = slices.unclaimed(0).unwrap();
    slices.scanned(0, whole, Some(id(u128::MAX - 1))).unwrap();
    assert_eq!(slices.unclaimed(1), None, "walk 0 holds one ID");
}

#[test]
#[should_panic(expected = "a scan finds tenants of its own slice only")]
fn a_tenant_outside_the_scan_is_refused() {
    let slices = slices(2);
    slices.unclaimed(0).unwrap();
    let upper = slices.unclaimed(1).unwrap();
    slices.scanned(1, upper, Some(id(0)));
}

/// What a load's walks did.
struct Driven {
    /// Tenants each walk claimed.
    claimed: Vec<Vec<u128>>,
    scans: usize,
}

/// Runs `walks` walks over `tenants`; `next` picks which of the scans in
/// flight, oldest first, returns.
fn drive(walks: usize, tenants: &BTreeSet<u128>, mut next: impl FnMut(usize) -> usize) -> Driven {
    let slices = slices(walks);
    let mut driven = Driven {
        claimed: vec![Vec::new(); walks],
        scans: 0,
    };
    // Each scan sees the slice as it was when the scan began.
    let mut in_flight = (0..walks)
        .filter_map(|walk| Some((walk, slices.unclaimed(walk)?)))
        .collect::<Vec<_>>();
    while !in_flight.is_empty() {
        let (walk, scan) = in_flight.remove(next(in_flight.len()));
        driven.scans += 1;
        let found = tenants.range(scan.first..=scan.last).next();
        driven.claimed[walk].extend(
            slices
                .scanned(walk, scan, found.copied().map(id))
                .map(TenantId::as_u128),
        );
        in_flight.extend(slices.unclaimed(walk).map(|scan| (walk, scan)));
    }
    driven
}

#[test]
fn walks_claim_every_tenant_once_in_any_order_of_scans() {
    // ULIDs of tenants created over a month, in bursts, beside the extremes.
    let created = 1_790_000_000_000_u128;
    let bursts = (0..40_u128).map(|tenant| {
        let at = created + (tenant / 10) * 7 * 86_400_000 + tenant % 10;
        (at << 80) | (tenant * 0x9E37_79B9_7F4A_7C15)
    });
    let tenants = bursts
        .chain([0, 1, 7, 8, u128::MAX - 1, u128::MAX])
        .collect::<BTreeSet<_>>();
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    let mut random = move |bound: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        usize::try_from(state % bound as u64).unwrap()
    };
    for walks in [1, 2, 3, 16, 64] {
        for round in 0..50 {
            let driven = match round {
                0 => drive(walks, &tenants, |_| 0),
                1 => drive(walks, &tenants, |in_flight| in_flight - 1),
                _ => drive(walks, &tenants, &mut random),
            };
            let mut all = driven.claimed.concat();
            assert_eq!(all.len(), tenants.len(), "{walks} walks, round {round}");
            all.sort_unstable();
            assert!(
                all.iter().eq(tenants.iter()),
                "{walks} walks, round {round}"
            );
        }
    }
}

/// Sharing the keyspace out costs few scans besides the one per tenant that a
/// single walk needs, and a database with no or few tenants stays cheap.
#[test]
fn tenants_are_shared_out_evenly_for_few_more_scans() {
    // Tenants created a second apart: a sliver of the ID space.
    for count in [0, 1, 2, 5, 1_000, 3_800] {
        let tenants = (0..count)
            .map(|tenant| ((1_790_000_000_000 + tenant * 1_000) << 80) | tenant)
            .collect::<BTreeSet<_>>();
        // Scans return in the order they began, as equal waits do.
        let Driven { claimed, scans } = drive(16, &tenants, |_| 0);
        let shared = claimed.iter().map(Vec::len).sum::<usize>();
        assert_eq!(shared, tenants.len());
        assert!(
            scans <= tenants.len() + tenants.len() / 10 + 200,
            "{scans} scans for {count} tenants"
        );
        let busiest = claimed.iter().map(Vec::len).max().unwrap();
        assert!(
            busiest <= tenants.len() / 16 + tenants.len() / 100 + 5,
            "one walk claimed {busiest} of {count} tenants"
        );
        assert_eq!(drive(1, &tenants, |_| 0).scans, tenants.len() + 1);
    }
}
