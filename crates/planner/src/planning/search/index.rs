//! Search index execution metadata contracts.

use super::input;
use crate::{catalog, error, ir};

pub(super) fn tenant_input_from_scope(
    index_id: &ir::NonEmptyString,
    scope: catalog::SearchIndexScope,
    tenant_value: input::SearchTenantValueInput,
    kind: catalog::SearchIndexKind,
) -> Result<ir::SearchTenantPlan, error::PlannerError> {
    match (scope, tenant_value) {
        (
            catalog::SearchIndexScope::Tenant { property },
            input::SearchTenantValueInput::Value(value),
        ) => Ok(ir::SearchTenantPlan::ScopedValue {
            property,
            value: ir::SearchTenantValuePlan::new(value).map_err(|_| {
                error::PlannerError::InvalidSearchTenantValue {
                    kind,
                    expected: error::SearchTenantValueExpected::NonNullPropertyInput,
                }
            })?,
        }),
        (
            catalog::SearchIndexScope::Tenant { property },
            input::SearchTenantValueInput::NotProvided,
        ) => Ok(ir::SearchTenantPlan::Scoped { property }),
        (catalog::SearchIndexScope::Unscoped, input::SearchTenantValueInput::NotProvided) => {
            Ok(ir::SearchTenantPlan::Unscoped)
        }
        (catalog::SearchIndexScope::Unscoped, input::SearchTenantValueInput::Value(_)) => {
            Err(error::PlannerError::InvalidSearchTenant {
                kind,
                index_id: index_id.clone(),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use helix_ast::value::{PropertyInput, PropertyValue};

    fn name(value: &str) -> ir::NonEmptyString {
        ir::NonEmptyString::new(value).unwrap()
    }

    fn tenant_value(value: PropertyInput) -> input::SearchTenantValueInput {
        input::SearchTenantValueInput::Value(ir::PropertyInputPlan::new(value).unwrap())
    }

    #[test]
    fn tenant_input_from_scope_rejects_invalid_scope_value_pairs() {
        let index_id = name("idx");
        assert!(matches!(
            tenant_input_from_scope(
                &index_id,
                catalog::SearchIndexScope::Unscoped,
                input::SearchTenantValueInput::NotProvided,
                catalog::SearchIndexKind::Text,
            )
            .unwrap(),
            ir::SearchTenantPlan::Unscoped
        ));
        assert!(matches!(
            tenant_input_from_scope(
                &index_id,
                catalog::SearchIndexScope::Tenant {
                    property: name("tenant_id")
                },
                input::SearchTenantValueInput::NotProvided,
                catalog::SearchIndexKind::Text,
            )
            .unwrap(),
            ir::SearchTenantPlan::Scoped { property } if property.as_ref() == "tenant_id"
        ));
        assert!(matches!(
            tenant_input_from_scope(
                &index_id,
                catalog::SearchIndexScope::Tenant {
                    property: name("tenant_id")
                },
                tenant_value(PropertyInput::from("tenant-a")),
                catalog::SearchIndexKind::Text,
            )
            .unwrap(),
            ir::SearchTenantPlan::ScopedValue { property, .. } if property.as_ref() == "tenant_id"
        ));

        assert!(matches!(
            tenant_input_from_scope(
                &index_id,
                catalog::SearchIndexScope::Unscoped,
                tenant_value(PropertyInput::from("tenant-a")),
                catalog::SearchIndexKind::Text,
            ),
            Err(error::PlannerError::InvalidSearchTenant { .. })
        ));
        assert!(matches!(
            tenant_input_from_scope(
                &index_id,
                catalog::SearchIndexScope::Tenant {
                    property: name("tenant_id")
                },
                tenant_value(PropertyInput::from(PropertyValue::Null)),
                catalog::SearchIndexKind::Vector,
            ),
            Err(error::PlannerError::InvalidSearchTenantValue {
                kind: catalog::SearchIndexKind::Vector,
                expected: error::SearchTenantValueExpected::NonNullPropertyInput,
            })
        ));
    }
}
