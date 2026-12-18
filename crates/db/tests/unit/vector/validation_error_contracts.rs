//! What a client is shown for every vector validation failure.
//!
//! A vector can be rejected on three paths: as a query argument, as a written
//! property, and as a stored row being decoded. Query and write rejections use
//! one conversion into [`HelixDbError`]; a stored row is converted into
//! [`VectorItemDecodeError`] first. Each case runs the real validator and the
//! real row decoder, converts the failure the way its path does, and pins the
//! message, the error code, and the statuses both transports derive from that
//! code.
//!
//! No vector that fits in memory makes the magnitude limit underivable, so
//! that failure is pinned on the two conversions themselves.

//! Regression contracts for finite vector-component magnitude safety.
//!
//! These tests use public or crate-private production boundaries and persisted
//! codecs so validation cannot pass through a parallel test-only path.

use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, DbReadOps, IsolationLevel};

use super::*;
use crate::config::VectorIndexDefinition;
use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::keys::indexes::vector::{
    VectorIndexMetadataKey, VectorItemKey, VectorKey, VectorSimHashKey, VectorStorageLane,
};
use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::error::HelixDbError;
use crate::index_lifecycle::{ValidatedDynamicIndexDefinition, ValidatedVectorIndexDefinition};
use crate::query_service::QueryServiceError;
use crate::search::vector::distance::{Cosine, Distance, Euclidean, Manhattan};
use crate::search::vector::domain::VectorMagnitudeDomainError;
use crate::search::vector::item::decode_item_borrowed;
use crate::search::vector::storage::migration::{
    LegacyVectorValidationMode, LegacyVectorValidationOutcome,
};
use crate::search::vector::storage::{VectorRowKeyspace, VectorRows};
use crate::search::vector::test_support::magnitude_oracle;
use crate::search::vector::unaligned_vector::UnalignedVector;
use crate::search::vector::*;

/// Everything a caller can observe about one database error.
#[derive(Debug, PartialEq)]
struct ClientView {
    message: String,
    code: &'static str,
    http_status: u16,
    grpc_code: i32,
    retryable: Option<bool>,
    invalid_vector_input: bool,
}

impl ClientView {
    /// Reads an error the way the HTTP and gRPC transports do.
    fn of(error: HelixDbError) -> Self {
        let message = error.to_string();
        let invalid_vector_input = error.is_invalid_vector_input();
        assert_eq!(error.index_error_code(), None, "{message}");
        let error = QueryServiceError::Db(error);
        assert_eq!(error.to_string(), format!("db error: {message}"));
        let code = error.error_code();
        let class = code.failure_class();
        Self {
            message,
            code: code.as_str(),
            http_status: class.http_status(),
            grpc_code: class.grpc_code(),
            retryable: class.retryable(),
            invalid_vector_input,
        }
    }

    /// A caller mistake: HTTP 400 and gRPC `INVALID_ARGUMENT`.
    fn rejected(message: &str, code: &'static str) -> Self {
        Self {
            message: message.to_owned(),
            code,
            http_status: 400,
            grpc_code: 3,
            retryable: None,
            invalid_vector_input: true,
        }
    }

    /// A database fault: HTTP 500 and gRPC `INTERNAL`.
    fn internal(message: &str) -> Self {
        Self {
            message: message.to_owned(),
            code: "internal_error",
            http_status: 500,
            grpc_code: 13,
            retryable: None,
            invalid_vector_input: false,
        }
    }
}

/// Decodes a row holding `values` under `metric` and returns why it failed.
fn stored_row_failure(
    metric: VectorDistanceMetric,
    values: &[f32],
    dimension: VectorDimension,
) -> VectorItemDecodeError {
    fn decode<D: Distance>(values: &[f32], dimension: VectorDimension) -> VectorItemDecodeError {
        decode_item::<D>(&encode_item(&Item::<D>::new(values.to_vec())), dimension)
            .expect_err("the stored row is invalid")
    }
    match metric {
        VectorDistanceMetric::Cosine => decode::<distance::Cosine>(values, dimension),
        VectorDistanceMetric::Euclidean => decode::<distance::Euclidean>(values, dimension),
        VectorDistanceMetric::Manhattan => decode::<distance::Manhattan>(values, dimension),
    }
}

#[test]
fn every_rejected_vector_keeps_its_message_code_and_statuses_on_each_path() {
    struct Case {
        name: &'static str,
        metric: VectorDistanceMetric,
        values: &'static [f32],
        request: ClientView,
        stored_row: ClientView,
    }

    let cases = [
        Case {
            name: "dimension mismatch",
            metric: VectorDistanceMetric::Euclidean,
            values: &[1.0, 2.0],
            request: ClientView::rejected(
                "Invalid vector dimension: expected 3, got 2",
                "invalid_vector_dimension",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: vector item dimension mismatch: expected 3, got 2",
            ),
        },
        Case {
            name: "not a number",
            metric: VectorDistanceMetric::Euclidean,
            values: &[1.0, f32::NAN, 3.0],
            request: ClientView::rejected(
                "Invalid vector component at index 1: value must be finite",
                "invalid_vector_component",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: vector item component 1 is not finite",
            ),
        },
        Case {
            name: "infinite",
            metric: VectorDistanceMetric::Cosine,
            values: &[1.0, 2.0, f32::NEG_INFINITY],
            request: ClientView::rejected(
                "Invalid vector component at index 2: value must be finite",
                "invalid_vector_component",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: vector item component 2 is not finite",
            ),
        },
        Case {
            name: "zero-norm cosine",
            metric: VectorDistanceMetric::Cosine,
            values: &[0.0, -0.0, 0.0],
            request: ClientView::rejected(
                "Invalid cosine vector: norm must be non-zero",
                "zero_norm_cosine_vector",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: cosine vector item norm must be non-zero",
            ),
        },
        Case {
            name: "Euclidean magnitude",
            metric: VectorDistanceMetric::Euclidean,
            values: &[1.0, -1e19, 0.0],
            request: ClientView::rejected(
                "Euclidean vector dimension 3 component 1 magnitude 10000000000000000000 \
                 exceeds inclusive maximum 3765425700000000000",
                "vector_component_magnitude_exceeded",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: Euclidean vector item dimension 3 component 1 magnitude \
                 10000000000000000000 exceeds inclusive maximum 3765425700000000000",
            ),
        },
        Case {
            name: "Manhattan magnitude",
            metric: VectorDistanceMetric::Manhattan,
            values: &[3e37, 0.0, 0.0],
            request: ClientView::rejected(
                "Manhattan vector dimension 3 component 0 magnitude \
                 30000000000000000000000000000000000000 exceeds inclusive maximum \
                 28356862000000000000000000000000000000",
                "vector_component_magnitude_exceeded",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: Manhattan vector item dimension 3 component 0 magnitude \
                 30000000000000000000000000000000000000 exceeds inclusive maximum \
                 28356862000000000000000000000000000000",
            ),
        },
    ];

    let dimension = VectorDimension::try_new(3).unwrap();
    for Case {
        name,
        metric,
        values,
        request,
        stored_row,
    } in cases
    {
        let Err(rejection) = ValidatedMetricVector::try_from_slice(values, metric, dimension)
        else {
            panic!("{name}: the vector was accepted");
        };
        assert_eq!(
            ClientView::of(HelixDbError::from(rejection.clone())),
            request,
            "{name}: query argument or written property"
        );
        assert_eq!(
            ClientView::of(HelixDbError::from(stored_row_failure(
                metric, values, dimension
            ))),
            stored_row,
            "{name}: decoded stored row"
        );
        assert_eq!(
            ClientView::of(HelixDbError::from(VectorItemDecodeError::from(rejection))),
            stored_row,
            "{name}: stored row conversion"
        );
    }
}

#[test]
fn an_underivable_magnitude_limit_keeps_each_paths_own_report() {
    for (cause, request_message) in [
        (
            VectorMagnitudeDomainError::DimensionArithmeticOverflow {
                dimension: usize::MAX,
            },
            format!(
                "Storage invariant violated: vector magnitude limit arithmetic overflowed for \
                 dimension {}",
                usize::MAX
            ),
        ),
        (
            VectorMagnitudeDomainError::InvalidComputedLimit {
                metric: VectorDistanceMetric::Manhattan,
                dimension: 7,
            },
            "Storage invariant violated: invalid Manhattan vector magnitude limit for dimension 7"
                .to_owned(),
        ),
    ] {
        let rejection = VectorValidationError::MagnitudeDomain(cause);
        assert_eq!(
            ClientView::of(HelixDbError::from(rejection.clone())),
            ClientView::internal(&request_message),
            "{cause:?}: query argument or written property"
        );
        assert_eq!(
            ClientView::of(HelixDbError::from(VectorItemDecodeError::from(rejection))),
            ClientView::internal("Invalid vector item: vector item dimension arithmetic overflow"),
            "{cause:?}: stored row"
        );
    }
}

#[test]
fn a_malformed_stored_row_keeps_its_message_and_internal_status() {
    let dimension = VectorDimension::try_new(3).unwrap();
    let encoded = encode_item(&Item::<distance::Cosine>::new(vec![1.0, 2.0, 3.0]));
    let header_bytes = vector_values::item::HEADER_LEN;
    let mut wrong_header = encoded.to_vec();
    wrong_header[0] ^= 1;

    for (row, message) in [
        (
            &encoded[..header_bytes - 1],
            format!(
                "Invalid vector item: vector item header too short: expected {header_bytes} \
                 bytes, got {}",
                header_bytes - 1
            ),
        ),
        (
            &wrong_header[..],
            "Invalid vector item: vector item header does not match its payload and bound \
             metric semantic"
                .to_owned(),
        ),
    ] {
        let failure = decode_item::<distance::Cosine>(row, dimension)
            .expect_err("the stored row is malformed");
        assert_eq!(
            ClientView::of(HelixDbError::from(failure)),
            ClientView::internal(&message)
        );
    }

    let ragged_payload = decode_item::<distance::Cosine>(&encoded[..encoded.len() - 1], dimension)
        .expect_err("the payload does not hold whole components");
    assert_eq!(
        ClientView::of(HelixDbError::from(ragged_payload)),
        ClientView::internal(
            "Invalid vector item: invalid vector item payload: Slice of bytes contains 3 too \
             many bytes to be decoded with the f32 codec."
        )
    );
}

const DIMENSION: usize = 2;

fn definition(metric: VectorDistanceMetric) -> ValidatedVectorIndexDefinition {
    let definition: ValidatedDynamicIndexDefinition =
        VectorIndexDefinition::new_node("Document", "embedding", DIMENSION, metric)
            .expect("magnitude fixture definition validates")
            .try_into()
            .expect("magnitude fixture V2 definition validates");
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition else {
        unreachable!("vector definition remains vector")
    };
    definition
}

async fn create_index<D: Distance>(name: &str) -> (Db, test_support::TestVectorIndex<D>) {
    let db = Db::open(name, Arc::new(InMemory::new()))
        .await
        .expect("magnitude fixture database opens");
    let index = test_support::searchable_index::<D>(format!("{name}-index"), DIMENSION);
    let transaction = db
        .begin(IsolationLevel::Snapshot)
        .expect("magnitude fixture create transaction opens");
    index
        .stage_create(
            &MeasuredVectorTransaction::new(&transaction),
            VectorIndexConfig::new(index.name(), "embedding", DIMENSION),
        )
        .await
        .expect("magnitude fixture index creates");
    transaction
        .commit()
        .await
        .expect("magnitude fixture index commits");
    (db, index)
}

async fn insert_committed<D: Distance>(
    db: &Db,
    index: &VectorIndex<D>,
    entity_id: u64,
    vector: &[f32],
) {
    let transaction = db
        .begin(IsolationLevel::Snapshot)
        .expect("magnitude fixture insert transaction opens");
    test_support::upsert(
        index,
        &MeasuredVectorTransaction::new(&transaction),
        entity_id,
        vector,
        None,
    )
    .await
    .expect("magnitude fixture vector inserts");
    transaction
        .commit()
        .await
        .expect("magnitude fixture vector commits");
}

async fn namespace_rows(
    read: &(impl DbReadOps + Send + Sync),
    keyspace: &VectorRowKeyspace,
) -> Vec<(Bytes, Bytes)> {
    let mut rows = Vec::new();
    for lane in VectorStorageLane::ALL {
        let prefix = keyspace.key(lane.prefix_key(keyspace.index_id()));
        let mut scan = read
            .scan_prefix(prefix, ..)
            .await
            .expect("magnitude fixture namespace scans");
        while let Some(row) = scan
            .next()
            .await
            .expect("magnitude fixture namespace row reads")
        {
            rows.push((row.key, row.value));
        }
    }
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    rows
}

fn record_rejection(
    failures: &mut Vec<String>,
    case: &str,
    result: Result<impl Sized, HelixDbError>,
    metric: VectorDistanceMetric,
    observed_magnitude: f32,
) {
    let inclusive_maximum =
        magnitude_oracle::inclusive_limit(metric, DIMENSION).expect("bounded metric has a limit");
    match result {
        Err(HelixDbError::InvalidVector(VectorValidationError::ComponentMagnitudeExceeded {
            metric: actual_metric,
            dimension,
            component_index,
            observed_magnitude: actual_magnitude,
            inclusive_maximum: actual_maximum,
        })) if actual_metric == metric
            && dimension == DIMENSION
            && component_index == 0
            && actual_magnitude == observed_magnitude
            && actual_maximum == inclusive_maximum => {}
        Err(error) => failures.push(format!(
            "{case}: returned {error:?}, expected VectorComponentMagnitudeExceeded {{ metric: {metric:?}, dimension: {DIMENSION}, component_index: 0, observed_magnitude: {observed_magnitude}, inclusive_maximum: {inclusive_maximum} }}"
        )),
        Ok(_) => failures.push(format!("{case}: accepted an out-of-domain finite vector")),
    }
}

/// Characterizes the independent limit oracle and every current float kernel.
#[test]
fn oracle_and_kernels_cover_numeric_boundaries() {
    for dimension in [1_usize, 15, 16, 17, 31, 32, 33, 1536, u32::MAX as usize] {
        for metric in [
            VectorDistanceMetric::Euclidean,
            VectorDistanceMetric::Manhattan,
        ] {
            let exact = magnitude_oracle::exact_limit(metric, dimension).unwrap();
            let limit = magnitude_oracle::inclusive_limit(metric, dimension).unwrap();
            let next = magnitude_oracle::next_up(limit);
            let production = crate::search::vector::domain::VectorComponentLimit::try_new(
                metric,
                VectorDimension::try_new(dimension).unwrap(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(production.metric(), metric);
            assert_eq!(production.dimension().get(), dimension);
            assert_eq!(production.inclusive_maximum(), limit);
            assert!(f64::from(limit) <= exact);
            assert!(f64::from(next) > exact);
            if dimension <= 1536 {
                let accepted = vec![limit; dimension];
                let mut outside = accepted.clone();
                outside[dimension - 1] = next;
                assert!(magnitude_oracle::accepts(metric, dimension, &accepted));
                assert!(!magnitude_oracle::accepts(metric, dimension, &outside));
            }
        }
    }
    assert_eq!(
        magnitude_oracle::inclusive_limit(VectorDistanceMetric::Cosine, DIMENSION),
        None
    );
    #[cfg(target_pointer_width = "64")]
    assert_eq!(
        crate::search::vector::domain::VectorComponentLimit::try_new(
            VectorDistanceMetric::Euclidean,
            VectorDimension::try_new(usize::MAX).unwrap(),
        ),
        Err(
            crate::search::vector::domain::VectorMagnitudeDomainError::DimensionArithmeticOverflow {
                dimension: usize::MAX,
            }
        )
    );

    for dimension in [1_usize, 15, 16, 17, 31, 32, 33, 1536] {
        let euclidean_limit =
            magnitude_oracle::inclusive_limit(VectorDistanceMetric::Euclidean, dimension).unwrap();
        let euclidean_left = vec![euclidean_limit; dimension];
        let euclidean_right = vec![-euclidean_limit; dimension];
        let euclidean_left_view = UnalignedVector::from_slice(&euclidean_left);
        let euclidean_right_view = UnalignedVector::from_slice(&euclidean_right);
        let scalar =
            kernel::euclidean_distance_non_optimized(&euclidean_left_view, &euclidean_right_view);
        let dispatched = kernel::euclidean_distance(&euclidean_left_view, &euclidean_right_view);
        let reverse = kernel::euclidean_distance(&euclidean_right_view, &euclidean_left_view);
        let oracle = magnitude_oracle::squared_euclidean(&euclidean_left, &euclidean_right);
        let relative_tolerance = (dimension as f64 * f64::from(f32::EPSILON)).max(1.0e-5);
        assert!(scalar.is_finite() && scalar >= 0.0);
        assert!(dispatched.is_finite() && dispatched >= 0.0);
        assert_eq!(dispatched, reverse);
        assert!(
            (f64::from(scalar) - oracle).abs() <= oracle * relative_tolerance,
            "dimension {dimension} scalar squared-Euclidean score differs from f64 oracle"
        );
        assert!(
            (f64::from(dispatched) - oracle).abs() <= oracle * relative_tolerance,
            "dimension {dimension} dispatched squared-Euclidean score differs from f64 oracle"
        );

        let manhattan_limit =
            magnitude_oracle::inclusive_limit(VectorDistanceMetric::Manhattan, dimension).unwrap();
        let manhattan_left = vec![manhattan_limit; dimension];
        let manhattan_right = vec![-manhattan_limit; dimension];
        let manhattan_left_view = UnalignedVector::from_slice(&manhattan_left);
        let manhattan_right_view = UnalignedVector::from_slice(&manhattan_right);
        let score = kernel::manhattan_distance(&manhattan_left_view, &manhattan_right_view);
        let reverse = kernel::manhattan_distance(&manhattan_right_view, &manhattan_left_view);
        let oracle = magnitude_oracle::manhattan(&manhattan_left, &manhattan_right);
        assert!(score.is_finite() && score >= 0.0);
        assert_eq!(score, reverse);
        assert!(
            (f64::from(score) - oracle).abs() <= oracle * relative_tolerance,
            "dimension {dimension} Manhattan score differs from f64 oracle"
        );
    }

    let euclidean_huge = UnalignedVector::from_slice(&[1.0e20_f32]);
    let euclidean_opposite = UnalignedVector::from_slice(&[-1.0e20_f32]);
    assert!(
        !kernel::euclidean_distance_non_optimized(&euclidean_huge, &euclidean_opposite).is_finite()
    );
    assert!(!kernel::euclidean_distance(&euclidean_huge, &euclidean_opposite).is_finite());
    let manhattan_huge = UnalignedVector::from_slice(&[f32::MAX]);
    let manhattan_opposite = UnalignedVector::from_slice(&[-f32::MAX]);
    assert!(!kernel::manhattan_distance(&manhattan_huge, &manhattan_opposite).is_finite());

    let special = [
        0.0,
        -0.0,
        f32::from_bits(1),
        -f32::from_bits(1),
        f32::MAX.sqrt(),
        -f32::MAX.sqrt(),
        1.0e20,
        -1.0e20,
        f32::MAX,
        -f32::MAX,
    ];
    for metric in [
        VectorDistanceMetric::Euclidean,
        VectorDistanceMetric::Manhattan,
    ] {
        let limit = magnitude_oracle::inclusive_limit(metric, DIMENSION).unwrap();
        for value in special {
            assert_eq!(
                magnitude_oracle::accepts(metric, DIMENSION, &[value, 0.0]),
                value.abs() <= limit
            );
        }
    }

    let generated_domains = [
        (VectorDistanceMetric::Euclidean, 1_usize),
        (VectorDistanceMetric::Euclidean, 15),
        (VectorDistanceMetric::Euclidean, 16),
        (VectorDistanceMetric::Euclidean, 17),
        (VectorDistanceMetric::Euclidean, 31),
        (VectorDistanceMetric::Euclidean, 32),
        (VectorDistanceMetric::Euclidean, 33),
        (VectorDistanceMetric::Euclidean, 1536),
        (VectorDistanceMetric::Manhattan, 1),
        (VectorDistanceMetric::Manhattan, 15),
        (VectorDistanceMetric::Manhattan, 16),
        (VectorDistanceMetric::Manhattan, 17),
        (VectorDistanceMetric::Manhattan, 31),
        (VectorDistanceMetric::Manhattan, 32),
        (VectorDistanceMetric::Manhattan, 33),
        (VectorDistanceMetric::Manhattan, 1536),
    ];
    let mut random_state = 0x5eed_5afe_cafe_babe_u64;
    for case in 0..128 {
        let (metric, dimension) = generated_domains[case % generated_domains.len()];
        let limit = magnitude_oracle::inclusive_limit(metric, dimension).unwrap();
        let mut generate_vector = || {
            (0..dimension)
                .map(|_| {
                    random_state = random_state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let unit = (random_state >> 32) as u32 as f64 / f64::from(u32::MAX);
                    (((unit * 2.0) - 1.0) * f64::from(limit)) as f32
                })
                .collect::<Vec<_>>()
        };
        let left = generate_vector();
        let right = generate_vector();
        assert!(magnitude_oracle::accepts(metric, dimension, &left));
        assert!(magnitude_oracle::accepts(metric, dimension, &right));
        let left_view = UnalignedVector::from_slice(&left);
        let right_view = UnalignedVector::from_slice(&right);
        let (score, reverse, oracle) = match metric {
            VectorDistanceMetric::Euclidean => (
                kernel::euclidean_distance(&left_view, &right_view),
                kernel::euclidean_distance(&right_view, &left_view),
                magnitude_oracle::squared_euclidean(&left, &right),
            ),
            VectorDistanceMetric::Manhattan => (
                kernel::manhattan_distance(&left_view, &right_view),
                kernel::manhattan_distance(&right_view, &left_view),
                magnitude_oracle::manhattan(&left, &right),
            ),
            VectorDistanceMetric::Cosine => unreachable!("generated domains exclude cosine"),
        };
        let relative_tolerance = (dimension as f64 * f64::from(f32::EPSILON)).max(1.0e-5);
        assert!(score.is_finite(), "{metric:?} dimension {dimension}");
        assert!(score >= 0.0, "{metric:?} dimension {dimension}");
        assert_eq!(score, reverse, "{metric:?} dimension {dimension}");
        assert!(
            (f64::from(score) - oracle).abs() <= oracle.abs().max(1.0) * relative_tolerance,
            "{metric:?} dimension {dimension}: score={score}, oracle={oracle}"
        );
    }
}

/// Proves accepted bytes/scores remain frozen and cosine keeps its full finite domain.
#[tokio::test]
async fn golden_inputs_preserve_existing_semantics() {
    let item = Item::<Euclidean>::new(vec![1.0, -2.0]);
    let mut expected = Vec::new();
    expected.extend_from_slice(&0.0_f32.to_ne_bytes());
    expected.extend_from_slice(&1.0_f32.to_ne_bytes());
    expected.extend_from_slice(&(-2.0_f32).to_ne_bytes());
    assert_eq!(encode_item(&item).as_ref(), expected);
    assert_eq!(
        Euclidean::distance(&Item::new(vec![1.0, 2.0]), &Item::new(vec![4.0, 6.0])),
        25.0
    );
    assert_eq!(
        Manhattan::distance(
            &Item::new(vec![1.0, -2.0, 3.0]),
            &Item::new(vec![-1.0, 2.0, 1.0])
        ),
        8.0
    );

    let (db, index) = create_index::<Cosine>("production-vector-magnitude-cosine-domain").await;
    insert_committed(&db, &index, 1, &[f32::MAX, f32::MAX]).await;
    let results = index
        .search(
            &db,
            &[f32::MAX, f32::MAX],
            &SearchParams::new(1).expect("cosine result count validates"),
        )
        .await
        .expect("cosine keeps accepting extreme finite non-zero vectors");
    assert_eq!(results.len(), 1);
    assert!(results[0].score().get().is_finite());
    db.close().await.expect("cosine fixture closes");
}

/// Requires current-row decoding to reject finite values outside the oracle domain.
#[test]
fn current_rows_fail_closed() {
    let dimension = VectorDimension::try_new(DIMENSION).unwrap();
    let euclidean_limit =
        magnitude_oracle::inclusive_limit(VectorDistanceMetric::Euclidean, DIMENSION).unwrap();
    let euclidean_next = magnitude_oracle::next_up(euclidean_limit);
    let exact = encode_item(&Item::<Euclidean>::new(vec![
        euclidean_limit,
        -euclidean_limit,
    ]));
    let outside = encode_item(&Item::<Euclidean>::new(vec![
        euclidean_next,
        -euclidean_limit,
    ]));
    assert!(decode_item_borrowed::<Euclidean>(&exact, dimension).is_ok());
    assert_eq!(
        decode_item_borrowed::<Euclidean>(&outside, dimension).unwrap_err(),
        VectorItemDecodeError::InvalidVector(VectorValidationError::ComponentMagnitudeExceeded {
            metric: VectorDistanceMetric::Euclidean,
            dimension: DIMENSION,
            component_index: 0,
            observed_magnitude: euclidean_next,
            inclusive_maximum: euclidean_limit,
        })
    );

    let manhattan_limit =
        magnitude_oracle::inclusive_limit(VectorDistanceMetric::Manhattan, DIMENSION).unwrap();
    let manhattan_next = magnitude_oracle::next_up(manhattan_limit);
    let exact = encode_item(&Item::<Manhattan>::new(vec![
        manhattan_limit,
        -manhattan_limit,
    ]));
    let outside = encode_item(&Item::<Manhattan>::new(vec![
        manhattan_next,
        -manhattan_limit,
    ]));
    assert!(decode_item_borrowed::<Manhattan>(&exact, dimension).is_ok());
    assert_eq!(
        decode_item_borrowed::<Manhattan>(&outside, dimension).unwrap_err(),
        VectorItemDecodeError::InvalidVector(VectorValidationError::ComponentMagnitudeExceeded {
            metric: VectorDistanceMetric::Manhattan,
            dimension: DIMENSION,
            component_index: 0,
            observed_magnitude: manhattan_next,
            inclusive_maximum: manhattan_limit,
        })
    );
}

async fn exercise_mutation_rejection<D: Distance>(
    name: &str,
    metric: VectorDistanceMetric,
) -> Vec<String> {
    let (db, base_index) = create_index::<D>(name).await;
    let limit = magnitude_oracle::inclusive_limit(metric, DIMENSION).unwrap();
    let outside = magnitude_oracle::next_up(limit);
    insert_committed(&db, &base_index, 99, &[limit, -limit]).await;
    let before = namespace_rows(&db, base_index.row_keyspace()).await;
    let index = test_support::index::<D>(base_index.name(), DIMENSION);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let result = test_support::upsert(
        &index,
        &MeasuredVectorTransaction::new(&transaction),
        1,
        &[outside, 0.0],
        None,
    )
    .await;
    let staged = namespace_rows(&transaction, index.row_keyspace()).await;
    transaction.rollback();
    let durable_after = namespace_rows(&db, index.row_keyspace()).await;

    let mut failures = Vec::new();
    record_rejection(
        &mut failures,
        &format!("{name} fresh insert"),
        result,
        metric,
        outside,
    );
    if staged != before {
        failures.push(format!(
            "{name} fresh insert staged vector rows before magnitude rejection"
        ));
    }
    if durable_after != before {
        failures.push(format!(
            "{name} fresh insert changed durable rows after rollback"
        ));
    }

    insert_committed(&db, &base_index, 2, &[0.25, -0.25]).await;
    let before = namespace_rows(&db, base_index.row_keyspace()).await;
    let index = test_support::index::<D>(base_index.name(), DIMENSION);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let result = test_support::upsert(&index, &measured, 2, &[outside, 0.0], Some(0)).await;
    let staged = namespace_rows(&transaction, index.row_keyspace()).await;
    let measurement = measured.measurement().unwrap();
    transaction.rollback();
    let durable_after = namespace_rows(&db, index.row_keyspace()).await;
    record_rejection(
        &mut failures,
        &format!("{name} upsert"),
        result,
        metric,
        outside,
    );
    if staged != before || measurement.operations() != 0 || measurement.encoded_bytes() != 0 {
        failures.push(format!(
            "{name} upsert staged writes before magnitude rejection"
        ));
    }
    if durable_after != before {
        failures.push(format!("{name} upsert changed durable rows after rollback"));
    }

    db.close().await.expect("mutation fixture closes");
    failures
}

/// Requires insert and upsert to reject before any row mutation.
#[tokio::test]
async fn mutations_reject_before_state_changes() {
    let mut failures = exercise_mutation_rejection::<Euclidean>(
        "production-vector-magnitude-euclidean-mutation",
        VectorDistanceMetric::Euclidean,
    )
    .await;
    failures.extend(
        exercise_mutation_rejection::<Manhattan>(
            "production-vector-magnitude-manhattan-mutation",
            VectorDistanceMetric::Manhattan,
        )
        .await,
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

async fn exercise_search_rejection<D: Distance>(
    name: &str,
    metric: VectorDistanceMetric,
    restricted: bool,
) -> Vec<String> {
    let (db, index) = create_index::<D>(name).await;
    insert_committed(&db, &index, 1, &[0.0, 0.0]).await;
    insert_committed(&db, &index, 2, &[1.0, -1.0]).await;
    let params = SearchParams::new(1).unwrap();
    let limit = magnitude_oracle::inclusive_limit(metric, DIMENSION).unwrap();
    let accepted = [limit, -limit];
    let outside = [magnitude_oracle::next_up(limit), -limit];
    let accepted_result = if restricted {
        index
            .search_restricted(
                &db,
                &accepted,
                &params,
                &RestrictedVectorCandidates::from_ids([1, 2]).unwrap(),
            )
            .await
    } else {
        index.search(&db, &accepted, &params).await
    };
    assert!(
        accepted_result.is_ok(),
        "{name} exact inclusive limit failed"
    );

    let outside_result = if restricted {
        index
            .search_restricted(
                &db,
                &outside,
                &params,
                &RestrictedVectorCandidates::from_ids([1, 2]).unwrap(),
            )
            .await
    } else {
        index.search(&db, &outside, &params).await
    };
    let catastrophic_result = if restricted {
        index
            .search_restricted(
                &db,
                &[f32::MAX, -f32::MAX],
                &params,
                &RestrictedVectorCandidates::from_ids([1, 2]).unwrap(),
            )
            .await
    } else {
        index.search(&db, &[f32::MAX, -f32::MAX], &params).await
    };
    db.close().await.expect("search fixture closes");

    let mut failures = Vec::new();
    record_rejection(
        &mut failures,
        &format!("{name} next-representable query"),
        outside_result,
        metric,
        outside[0],
    );
    record_rejection(
        &mut failures,
        &format!("{name} catastrophic finite query"),
        catastrophic_result,
        metric,
        f32::MAX,
    );
    failures
}

/// Requires unrestricted search to reject before an invalid score reaches ordering.
#[tokio::test]
async fn queries_reject_before_hnsw_scoring() {
    let mut failures = exercise_search_rejection::<Euclidean>(
        "production-vector-magnitude-euclidean-search",
        VectorDistanceMetric::Euclidean,
        false,
    )
    .await;
    failures.extend(
        exercise_search_rejection::<Manhattan>(
            "production-vector-magnitude-manhattan-search",
            VectorDistanceMetric::Manhattan,
            false,
        )
        .await,
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Requires restricted search to enforce the same numeric domain.
#[tokio::test]
async fn restricted_queries_match_unrestricted_validation() {
    let mut failures = exercise_search_rejection::<Euclidean>(
        "production-vector-magnitude-euclidean-restricted",
        VectorDistanceMetric::Euclidean,
        true,
    )
    .await;
    failures.extend(
        exercise_search_rejection::<Manhattan>(
            "production-vector-magnitude-manhattan-restricted",
            VectorDistanceMetric::Manhattan,
            true,
        )
        .await,
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

async fn exercise_legacy_rejection<D: Distance>(
    name: &str,
    metric: VectorDistanceMetric,
) -> Option<String> {
    let db = Db::open(name, Arc::new(InMemory::new()))
        .await
        .expect("legacy magnitude database opens");
    let definition = definition(metric);
    let physical_name = format!("{name}-physical");
    let keyspace =
        VectorRowKeyspace::from_legacy_name(physical_name.clone(), DataScope::LegacyUnscoped);
    let mut metadata = VectorIndexMetadata::new(VectorIndexConfig::from_v2_definition(
        &definition,
        &physical_name,
    ));
    metadata.entry_point = Some(1);
    metadata.count = 1;
    let limit = magnitude_oracle::inclusive_limit(metric, DIMENSION).unwrap();
    let outside = magnitude_oracle::next_up(limit);
    let item = encode_item(&Item::<D>::new(vec![outside, 0.0]));
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            keyspace.key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                keyspace.index_id(),
            ))),
            Bytes::copy_from_slice(
                &crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract(
                    &metadata,
                ),
            ),
        )
        .unwrap();
    transaction
        .put(
            keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                keyspace.index_id(),
                1,
            ))),
            Bytes::copy_from_slice(&encode_simhash(0)),
        )
        .unwrap();
    transaction
        .put(
            keyspace.key(VectorKey::Vector(VectorItemKey::new(
                keyspace.index_id(),
                0,
                1,
            ))),
            item,
        )
        .unwrap();
    transaction.commit().await.unwrap();
    let outcome = VectorRows::new(&db, &keyspace)
        .validate_legacy_physical::<D>(
            VectorStorageLane::Layer0,
            None,
            &definition,
            LegacyVectorValidationMode::ReadOnly,
            usize::MAX,
            u64::MAX,
        )
        .await
        .unwrap();
    db.close().await.expect("legacy magnitude database closes");
    if matches!(outcome, LegacyVectorValidationOutcome::Invalid { .. }) {
        None
    } else {
        Some(format!(
            "{name}: legacy physical validation accepted an out-of-domain item"
        ))
    }
}

/// Requires frozen legacy physical validation to fail before adoption.
#[tokio::test]
async fn legacy_rows_block_adoption_validation() {
    let mut failures = Vec::new();
    if let Some(failure) = exercise_legacy_rejection::<Euclidean>(
        "production-vector-magnitude-euclidean-legacy",
        VectorDistanceMetric::Euclidean,
    )
    .await
    {
        failures.push(failure);
    }
    if let Some(failure) = exercise_legacy_rejection::<Manhattan>(
        "production-vector-magnitude-manhattan-legacy",
        VectorDistanceMetric::Manhattan,
    )
    .await
    {
        failures.push(failure);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn exact_limit(metric: VectorDistanceMetric, dimension: usize) -> f64 {
    match metric {
        VectorDistanceMetric::Euclidean => (f64::from(f32::MAX) / (8.0 * dimension as f64)).sqrt(),
        VectorDistanceMetric::Manhattan => f64::from(f32::MAX) / (4.0 * dimension as f64),
        VectorDistanceMetric::Cosine => unreachable!("cosine has no magnitude limit"),
    }
}

fn next_up(value: f32) -> f32 {
    f32::from_bits(value.to_bits() + 1)
}

#[test]
fn limits_round_down_for_every_boundary_dimension() {
    for dimension in [1_usize, 15, 16, 17, 31, 32, 33, 1536, u32::MAX as usize] {
        let dimension = VectorDimension::try_new(dimension).unwrap();
        for metric in [
            VectorDistanceMetric::Euclidean,
            VectorDistanceMetric::Manhattan,
        ] {
            let limit = VectorComponentLimit::try_new(metric, dimension)
                .unwrap()
                .unwrap();
            let exact = exact_limit(metric, dimension.get());
            assert_eq!(limit.metric(), metric);
            assert_eq!(limit.dimension(), dimension);
            assert!(limit.inclusive_maximum().is_finite());
            assert!(limit.inclusive_maximum() > 0.0);
            assert!(f64::from(limit.inclusive_maximum()) <= exact);
            assert!(f64::from(next_up(limit.inclusive_maximum())) > exact);
        }
    }
    assert_eq!(
        VectorComponentLimit::try_new(
            VectorDistanceMetric::Cosine,
            VectorDimension::try_new(3).unwrap()
        )
        .unwrap(),
        None
    );
}

#[test]
fn exact_limits_are_accepted_and_adjacent_values_are_rejected() {
    for dimension in [1_usize, 15, 16, 17, 31, 32, 33, 1536] {
        let dimension = VectorDimension::try_new(dimension).unwrap();
        for metric in [
            VectorDistanceMetric::Euclidean,
            VectorDistanceMetric::Manhattan,
        ] {
            let limit = VectorComponentLimit::try_new(metric, dimension)
                .unwrap()
                .unwrap()
                .inclusive_maximum();
            ValidatedMetricVector::try_from_vec(vec![limit; dimension.get()], metric, dimension)
                .unwrap();
            assert!(matches!(
                ValidatedMetricVector::try_from_vec(
                    vec![next_up(limit); dimension.get()],
                    metric,
                    dimension
                ),
                Err(VectorValidationError::ComponentMagnitudeExceeded {
                    component_index: 0,
                    observed_magnitude,
                    inclusive_maximum,
                    ..
                }) if observed_magnitude == next_up(limit) && inclusive_maximum == limit
            ));
        }
    }
}

#[test]
fn validation_order_and_cosine_domain_are_explicit() {
    let dimension = VectorDimension::try_new(2).unwrap();
    assert!(matches!(
        ValidatedMetricVector::try_from_slice(&[0.0], VectorDistanceMetric::Euclidean, dimension),
        Err(VectorValidationError::DimensionMismatch(_))
    ));
    assert!(matches!(
        ValidatedMetricVector::try_from_slice(
            &[f32::NAN, 0.0],
            VectorDistanceMetric::Cosine,
            dimension
        ),
        Err(VectorValidationError::NonFiniteComponent { index: 0 })
    ));
    assert!(matches!(
        ValidatedMetricVector::try_from_slice(
            &[0.0, -0.0],
            VectorDistanceMetric::Cosine,
            dimension
        ),
        Err(VectorValidationError::ZeroNormCosineVector)
    ));
    let validated = ValidatedMetricVector::try_from_slice(
        &[f32::MAX, f32::MAX],
        VectorDistanceMetric::Cosine,
        dimension,
    )
    .unwrap();
    assert_eq!(validated.metric(), VectorDistanceMetric::Cosine);
    assert_eq!(validated.dimension(), dimension);
}
