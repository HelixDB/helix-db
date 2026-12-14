use std::collections::BTreeMap;

use super::super::super::test_support;
use super::*;

fn name(value: &str) -> ir::NonEmptyString {
    test_support::name(value)
}

fn noop_subplan() -> exec::ExecutableSubplan {
    test_support::subplan(
        vec![test_support::step(1, Vec::new(), exec::ExecOp::Noop)],
        1,
    )
}

async fn static_frames(value: AstPropertyValue) -> Result<Vec<ForEachParamFrame>> {
    let db = test_support::open_db("foreach-static-values").await;
    let param = name("item");
    let ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default().with_value(param.clone(), value),
    );

    ctx.foreach_param_frames(&param)
}

async fn query_frames(value: QueryValue) -> Result<Vec<ForEachParamFrame>> {
    let db = test_support::open_db("foreach-query-values").await;
    let param = name("item");
    let ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default().with_query_value(param.clone(), value),
    );

    ctx.foreach_param_frames(&param)
}

fn error_message<T>(result: Result<T>) -> String {
    result.err().expect("operation should fail").to_string()
}

#[tokio::test]
async fn static_array_parameters_expand_object_rows_to_ast_frames() {
    assert_eq!(
        static_frames(AstPropertyValue::array([
            AstPropertyValue::object([
                ("externalId", AstPropertyValue::from("u-1")),
                ("tier", AstPropertyValue::from("premium")),
            ]),
            AstPropertyValue::object([
                ("externalId", AstPropertyValue::from("u-2")),
                ("tier", AstPropertyValue::from("free")),
            ]),
        ]))
        .await
        .expect("static foreach frames"),
        vec![
            ForEachParamFrame::Ast(vec![
                (name("externalId"), AstPropertyValue::from("u-1")),
                (name("tier"), AstPropertyValue::from("premium")),
            ]),
            ForEachParamFrame::Ast(vec![
                (name("externalId"), AstPropertyValue::from("u-2")),
                (name("tier"), AstPropertyValue::from("free")),
            ]),
        ]
    );
}

#[tokio::test]
async fn query_array_parameters_expand_object_rows_to_query_frames() {
    assert_eq!(
        query_frames(QueryValue::Array(vec![
            QueryValue::Object(BTreeMap::from([
                (
                    "externalId".to_string(),
                    QueryValue::String("u-1".to_string()),
                ),
                (
                    "tier".to_string(),
                    QueryValue::String("premium".to_string()),
                ),
            ])),
            QueryValue::Object(BTreeMap::from([
                (
                    "externalId".to_string(),
                    QueryValue::String("u-2".to_string()),
                ),
                ("tier".to_string(), QueryValue::String("free".to_string()),),
            ])),
        ]))
        .await
        .expect("query foreach frames"),
        vec![
            ForEachParamFrame::Query(vec![
                (name("externalId"), QueryValue::String("u-1".to_string()),),
                (name("tier"), QueryValue::String("premium".to_string()),),
            ]),
            ForEachParamFrame::Query(vec![
                (name("externalId"), QueryValue::String("u-2".to_string()),),
                (name("tier"), QueryValue::String("free".to_string())),
            ]),
        ]
    );
}

#[tokio::test]
async fn foreach_param_frames_reject_non_object_contract_violations() {
    assert!(
        error_message(static_frames(AstPropertyValue::I64Array(vec![1, 2])).await)
            .contains("array of objects")
    );
    assert!(error_message(
        static_frames(AstPropertyValue::Array(vec![AstPropertyValue::String(
            "not-an-object".to_string()
        )]))
        .await
    )
    .contains("items to be objects"));
    assert!(error_message(
        static_frames(AstPropertyValue::Array(vec![AstPropertyValue::Object(
            BTreeMap::from([(String::new(), AstPropertyValue::I64(1))])
        )]))
        .await
    )
    .contains("field names must not be empty"));
    assert!(error_message(query_frames(QueryValue::I64(1)).await).contains("array of objects"));
    assert!(error_message(
        query_frames(QueryValue::Array(vec![QueryValue::String(
            "not-an-object".to_string()
        )]))
        .await
    )
    .contains("items to be objects"));
    assert!(error_message(
        query_frames(QueryValue::Array(vec![QueryValue::Object(BTreeMap::from(
            [(String::new(), QueryValue::I64(1))]
        ))]))
        .await
    )
    .contains("field names must not be empty"));
}

#[tokio::test]
async fn foreach_param_frames_prefer_static_binding_over_dynamic_binding() {
    let db = test_support::open_db("foreach-static-over-query").await;
    let param = name("item");
    let ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default()
            .with_value(
                param.clone(),
                AstPropertyValue::array([AstPropertyValue::object([(
                    "id",
                    AstPropertyValue::from("static"),
                )])]),
            )
            .with_query_value(
                param.clone(),
                QueryValue::Array(vec![QueryValue::Object(BTreeMap::from([(
                    "id".to_string(),
                    QueryValue::String("dynamic".to_string()),
                )]))]),
            ),
    );

    assert_eq!(
        ctx.foreach_param_frames(&param).expect("static values win"),
        vec![ForEachParamFrame::Ast(vec![(
            name("id"),
            AstPropertyValue::from("static")
        )])]
    );
}

#[tokio::test]
async fn foreach_param_frames_reject_missing_binding() {
    let db = test_support::open_db("foreach-missing-param").await;
    let param = name("missing");
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let err = ctx
        .foreach_param_frames(&param)
        .expect_err("missing foreach parameter should fail");

    assert!(err
        .to_string()
        .contains("foreach parameter `missing` is not bound"));
}

#[tokio::test]
async fn empty_foreach_returns_empty_stream_without_executing_body() {
    let db = test_support::open_db("foreach-empty").await;
    let param = name("item");
    let mut ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default()
            .with_value(param.clone(), AstPropertyValue::Array(Vec::new())),
    );

    let result = ctx
        .execute_foreach(&param, &noop_subplan())
        .await
        .expect("empty foreach executes");

    assert_eq!(result, ExecutionValue::Stream(Vec::new()));
}

#[tokio::test]
async fn foreach_restores_static_and_query_bindings_after_body_error() {
    let db = test_support::open_db("foreach-restore-after-error").await;
    let param = name("item");
    let missing = name("missing");
    let mut ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default()
            .with_value(
                param.clone(),
                AstPropertyValue::array([AstPropertyValue::object([(
                    "id",
                    AstPropertyValue::from("u-1"),
                )])]),
            )
            .with_query_value(param.clone(), QueryValue::String("original".into())),
    );
    let body = test_support::subplan(
        vec![test_support::step(
            1,
            Vec::new(),
            exec::ExecOp::Access {
                plan: Box::new(exec::ExecAccessPlan::Node(
                    exec::ExecNodeAccessPlan::FromParam { param: missing },
                )),
            },
        )],
        1,
    );

    let err = ctx
        .execute_foreach(&param, &body)
        .await
        .expect_err("body failure should propagate");

    assert!(err.to_string().contains("is not bound"));
    assert_eq!(
        ctx.params.values.get(&param),
        Some(&AstPropertyValue::array([AstPropertyValue::object([(
            "id",
            AstPropertyValue::from("u-1")
        )])]))
    );
    assert_eq!(
        ctx.params.query_values.get(&param),
        Some(&QueryValue::String("original".to_string()))
    );
}

#[test]
fn foreach_frame_apply_overrides_matching_static_and_query_fields() {
    let id = name("id");
    let stable = name("stable");
    let mut params = context::ParamBindings::default()
        .with_value(id.clone(), AstPropertyValue::from("old-static"))
        .with_value(stable.clone(), AstPropertyValue::from("unchanged"))
        .with_query_value(name("other"), QueryValue::I64(2));
    let Some(AstPropertyValue::String(stable_value)) = params.values.get(&stable) else {
        panic!("stable parameter should be a string");
    };
    let stable_pointer = stable_value.as_ptr();

    let restore = ForEachParamFrame::Query(vec![(
        id.clone(),
        QueryValue::String("new-query".to_string()),
    )])
    .apply_to(&mut params, None);

    assert!(!params.values.contains_key(&id));
    assert_eq!(
        params.query_values.get(&id),
        Some(&QueryValue::String("new-query".to_string()))
    );
    let Some(AstPropertyValue::String(stable_value)) = params.values.get(&stable) else {
        panic!("untouched parameter should remain a string");
    };
    assert_eq!(stable_value.as_ptr(), stable_pointer);

    restore.restore(&mut params);
    assert_eq!(
        params.values.get(&id),
        Some(&AstPropertyValue::from("old-static"))
    );
    assert!(!params.query_values.contains_key(&id));
}

/// A declared field the row omits is unbound for the iteration, value
/// and type, and comes back afterwards; a bound field carries its
/// declared type.
#[test]
fn foreach_frame_apply_unbinds_declared_fields_the_row_omits() {
    let (at, name_field, stable) = (name("at"), name("name"), name("stable"));
    let declared = ast_query::ObjectFields::new([
        ("name", ast_query::QueryParamType::String),
        (
            "at",
            ast_query::QueryParamType::Nullable(Box::new(ast_query::QueryParamType::DateTime)),
        ),
    ])
    .unwrap();
    let mut params = context::ParamBindings::default()
        .with_value(at.clone(), AstPropertyValue::from("old-static"))
        .with_query_value(at.clone(), QueryValue::DateTime(1))
        .with_query_value(stable.clone(), QueryValue::I64(2));
    params
        .query_types
        .insert(at.clone(), ast_query::QueryParamType::DateTime);
    let before = params.clone();

    let restore = ForEachParamFrame::Query(vec![(
        name_field.clone(),
        QueryValue::String("row".to_string()),
    )])
    .apply_to(&mut params, Some(&declared));

    assert!(restore.binds(&at));
    assert!(!params.values.contains_key(&at));
    assert!(!params.query_values.contains_key(&at));
    assert!(!params.query_types.contains_key(&at));
    assert_eq!(
        params.query_types.get(&name_field),
        Some(&ast_query::QueryParamType::String)
    );
    assert_eq!(params.query_values.get(&stable), Some(&QueryValue::I64(2)));

    restore.restore(&mut params);
    assert_eq!(params, before);

    // Without a declaration, only the row's own fields are bound.
    let restore = ForEachParamFrame::Query(vec![(
        name_field.clone(),
        QueryValue::String("row".to_string()),
    )])
    .apply_to(&mut params, None);
    assert_eq!(params.query_values.get(&at), Some(&QueryValue::DateTime(1)));
    assert!(!params.query_types.contains_key(&name_field));
    restore.restore(&mut params);
    assert_eq!(params, before);
}
