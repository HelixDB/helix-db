use std::sync::Arc;
use std::time::Duration;

use super::*;

async fn test_db(name: &str) -> slatedb::Db {
    slatedb::Db::open(
        name,
        Arc::new(slatedb::object_store::memory::InMemory::new()),
    )
    .await
    .expect("scope gate test database opens")
}

#[tokio::test]
async fn lifecycle_scope_waits_for_catalog_and_mutations_but_not_other_scopes() {
    let gates = Arc::new(IndexScopeGates::default());
    let first_scope = DataScope::LegacyUnscoped;
    let other_scope = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(7));
    let catalog = gates.catalog_permit(first_scope).await;
    let mutation = gates.mutation_permit(first_scope).await;
    let waiting = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.lifecycle_permit(first_scope).await })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());

    let other = gates.lifecycle_permit(other_scope).await;
    drop(other);
    drop(catalog);
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    drop(mutation);
    drop(waiting.await.expect("lifecycle waiter joins"));
}

#[tokio::test]
async fn catalog_changes_wait_for_planning_but_not_active_mutations() {
    let gates = Arc::new(IndexScopeGates::default());
    let scope = DataScope::LegacyUnscoped;
    let mutation = gates.mutation_permit(scope).await;
    let catalog_change = gates.catalog_change_permit(scope).await;
    drop(catalog_change);

    let catalog = gates.catalog_permit(scope).await;
    let waiting = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.catalog_change_permit(scope).await })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    drop(catalog);
    drop(waiting.await.expect("catalog-change waiter joins"));
    drop(mutation);
}

/// Gated build steps of one scope queue on its build-step gate, so a
/// graph write that arrives behind several of them waits for one step's
/// exclusive turn, not for all of them: the fair mutation gate only ever
/// holds one step's wait.
#[tokio::test]
async fn graph_writes_wait_behind_one_queued_build_step() {
    let gates = Arc::new(IndexScopeGates::default());
    let db = Arc::new(test_db("graph-writes-wait-behind-one-step").await);
    let scope = DataScope::LegacyUnscoped;
    let settle = Duration::from_millis(20);
    let writing = gates.mutation_permit(scope).await;
    let (acquired, mut acquisitions) = tokio::sync::mpsc::unbounded_channel();
    let mut releases = Vec::new();
    for step in 0..3 {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        releases.push(release);
        let (gates, db, acquired) = (Arc::clone(&gates), Arc::clone(&db), acquired.clone());
        tokio::spawn(async move {
            let permit = gates
                .step_permit(&db, scope, StepGate::WriteFence)
                .await
                .expect("the step uploads nothing");
            acquired.send(step).expect("the test awaits acquisitions");
            let _ = released.await;
            drop(permit);
        });
    }
    tokio::time::sleep(settle).await;
    let next_write = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.mutation_permit(scope).await })
    };
    tokio::time::sleep(settle).await;
    drop(writing);
    let first = acquisitions.recv().await.expect("one step takes the fence");
    tokio::time::sleep(settle).await;
    assert!(
        !next_write.is_finished(),
        "the step holding the fence excludes writes"
    );
    releases
        .remove(first)
        .send(())
        .expect("the step awaits its release");
    let write = tokio::time::timeout(Duration::from_secs(1), next_write)
        .await
        .expect("the write is next, not behind every queued step")
        .expect("the write joins");
    assert!(
        acquisitions.try_recv().is_err(),
        "no other step holds the fence while the write runs"
    );
    drop(write);
    for release in releases {
        let _ = release.send(());
    }
}

/// Each step gate excludes exactly what its holder needs: none nothing,
/// the write fence only graph transactions, and the lifecycle permit
/// planning too. Only the lifecycle permit advances the catalog version.
#[tokio::test]
async fn step_gates_exclude_only_what_their_step_needs() {
    let gates = Arc::new(IndexScopeGates::default());
    let db = test_db("step-gates-exclude-only-their-needs").await;
    let scope = DataScope::LegacyUnscoped;
    let wait = Duration::from_millis(50);
    for (gate, fences_writers, gates_planning) in [
        (StepGate::None, false, false),
        (StepGate::WriteFence, true, false),
        (StepGate::Lifecycle, true, true),
    ] {
        let before = gates.catalog_permit(scope).await.version();
        let held = gates
            .step_permit(&db, scope, gate)
            .await
            .expect("the step uploads nothing");
        let mutation = tokio::time::timeout(wait, gates.mutation_permit(scope)).await;
        assert_eq!(
            mutation.is_err(),
            fences_writers,
            "{gate:?} and graph writes"
        );
        drop(mutation);
        let planning = tokio::time::timeout(wait, gates.catalog_permit(scope)).await;
        assert_eq!(planning.is_err(), gates_planning, "{gate:?} and planning");
        drop(planning);
        drop(held);
        assert_eq!(
            gates.catalog_permit(scope).await.version() != before,
            gates_planning,
            "{gate:?}: only a gate that excludes planning advances the version"
        );
    }
}

/// A write fence never waits for a catalog permit, so the chain a fenced
/// step can sit at the head of always drains: a graph transaction holding
/// shared catalog authority queues for the fenced mutation gate, an
/// activation queues for exclusive catalog authority behind it, and later
/// planning queues behind the activation.
#[tokio::test]
async fn a_fenced_step_never_deadlocks_writers_activation_or_planning() {
    let gates = Arc::new(IndexScopeGates::default());
    let scope = DataScope::LegacyUnscoped;
    let fence = gates.write_fence_permit(scope).await;
    let writer = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move {
            let catalog = gates.catalog_permit(scope).await;
            let mutation = gates.mutation_permit(scope).await;
            drop((catalog, mutation));
        })
    };
    while gates.catalog_permit_holders(scope) < 1 {
        tokio::task::yield_now().await;
    }
    let activation = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { drop(gates.lifecycle_permit(scope).await) })
    };
    while gates.catalog_permit_holders(scope) < 2 {
        tokio::task::yield_now().await;
    }
    let planning = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.catalog_permit(scope).await.version() })
    };
    tokio::task::yield_now().await;
    assert!(!writer.is_finished(), "the writer waits for the fence");
    assert!(!activation.is_finished(), "activation waits for the writer");
    assert!(!planning.is_finished(), "planning queues behind activation");

    drop(fence);
    tokio::time::timeout(Duration::from_secs(5), async {
        writer.await.expect("writer joins");
        activation.await.expect("activation joins");
        planning.await.expect("planning joins")
    })
    .await
    .expect("the chain drains once the fence is released");
}

#[tokio::test]
async fn catalog_refreshes_serialize_only_within_the_same_scope() {
    let gates = Arc::new(IndexScopeGates::default());
    let first_scope = DataScope::LegacyUnscoped;
    let other_scope = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(7));
    let first = gates.catalog_refresh_permit(first_scope).await;
    let waiting = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.catalog_refresh_permit(first_scope).await })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());

    let other = gates.catalog_refresh_permit(other_scope).await;
    drop(other);
    drop(first);
    drop(waiting.await.expect("same-scope refresh waiter joins"));
}

#[tokio::test]
async fn exclusive_catalog_permits_advance_only_their_own_scope_version() {
    let gates = Arc::new(IndexScopeGates::default());
    let scope = DataScope::LegacyUnscoped;
    let other_scope = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(7));
    let initial = gates.catalog_permit(scope).await.version();
    let other_initial = gates.catalog_permit(other_scope).await.version();

    drop(gates.mutation_permit(scope).await);
    drop(gates.catalog_refresh_permit(scope).await);
    let shared = gates.catalog_permit(scope).await;
    let concurrent_shared = gates.catalog_permit(scope).await;
    assert_eq!(shared.version(), initial);
    assert_eq!(concurrent_shared.version(), initial);
    drop((shared, concurrent_shared));

    drop(gates.catalog_change_permit(scope).await);
    let after_change = gates.catalog_permit(scope).await.version();
    assert_eq!(after_change.0, initial.0 + 1);

    drop(gates.lifecycle_permit(scope).await);
    let after_lifecycle = gates.catalog_permit(scope).await.version();
    assert_eq!(after_lifecycle.0, after_change.0 + 1);

    assert_eq!(
        gates.catalog_permit(other_scope).await.version(),
        other_initial,
        "another scope's catalog changes never invalidate this scope"
    );
}

#[tokio::test]
async fn shared_permit_queued_behind_an_exclusive_one_observes_its_advance() {
    let gates = Arc::new(IndexScopeGates::default());
    let scope = DataScope::LegacyUnscoped;
    let before = gates.catalog_permit(scope).await.version();
    for exclusive in [true, false] {
        let held: Box<dyn std::any::Any + Send> = if exclusive {
            Box::new(gates.catalog_change_permit(scope).await)
        } else {
            Box::new(gates.lifecycle_permit(scope).await)
        };
        let waiting = {
            let gates = Arc::clone(&gates);
            tokio::spawn(async move { gates.catalog_permit(scope).await.version() })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "planning waits for the change");
        drop(held);
        let observed = waiting.await.expect("shared waiter joins");
        assert_ne!(observed, before, "the waiter must see the released change");
    }
    assert_eq!(gates.catalog_permit(scope).await.version().0, before.0 + 2);
}

#[tokio::test]
async fn catalog_gates_keep_their_version_after_every_permit_drops() {
    let gates = IndexScopeGates::default();
    let scope = DataScope::LegacyUnscoped;
    drop(gates.catalog_change_permit(scope).await);
    assert_eq!(
        gates.catalog_permit_holders(scope),
        0,
        "no permit holds the catalog gate"
    );
    assert_eq!(
        gates.catalog_permit(scope).await.version().0,
        1,
        "an idle gate must not restart the version a cached catalog recorded"
    );
}

#[tokio::test]
async fn poisoned_registries_recover_without_losing_scope_exclusion() {
    let gates = Arc::new(IndexScopeGates::default());
    let poison_scope_gates = {
        let gates = Arc::clone(&gates);
        std::thread::spawn(move || {
            let _guard = gates.gates.lock().expect("scope registry starts healthy");
            panic!("poison scope registry");
        })
    };
    assert!(poison_scope_gates.join().is_err());
    let poison_catalog_gates = {
        let gates = Arc::clone(&gates);
        std::thread::spawn(move || {
            let _guard = gates
                .catalogs
                .lock()
                .expect("catalog scope registry starts healthy");
            panic!("poison catalog scope registry");
        })
    };
    assert!(poison_catalog_gates.join().is_err());
    let poison_catalog_refresh_gates = {
        let gates = Arc::clone(&gates);
        std::thread::spawn(move || {
            let _guard = gates
                .catalog_refreshes
                .lock()
                .expect("catalog refresh registry starts healthy");
            panic!("poison catalog refresh registry");
        })
    };
    assert!(poison_catalog_refresh_gates.join().is_err());

    let scope = DataScope::LegacyUnscoped;
    let catalog = gates.catalog_permit(scope).await;
    let mutation = gates.mutation_permit(scope).await;
    let waiting = {
        let gates = Arc::clone(&gates);
        tokio::spawn(async move { gates.lifecycle_permit(scope).await })
    };
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    drop(catalog);
    drop(mutation);
    drop(waiting.await.expect("lifecycle waiter joins"));

    let refresh = gates.catalog_refresh_permit(scope).await;
    drop(refresh);
    let before = gates.catalog_permit(scope).await.version();
    drop(gates.catalog_change_permit(scope).await);
    assert_eq!(gates.catalog_permit(scope).await.version().0, before.0 + 1);
}
