use super::AccessFilterRewrite;
use crate::{analysis, ir, logical};

pub(in crate::rules) fn simplify_access_filter(
    filter: &logical::AccessFilter,
) -> AccessFilterRewrite {
    if filter.access().is_direct_empty()
        || analysis::predicate_is_statically_tautological(filter.predicate().as_ref())
    {
        AccessFilterRewrite::Rewritten(filter.access().clone())
    } else if analysis::scalar_property_conjunction_is_impossible(filter.predicate().as_ref()) {
        AccessFilterRewrite::Rewritten(filter.access().empty_like())
    } else if let Some(access_label) = filter.access().common_label() {
        simplify_access_filter_for_label(filter, access_label)
    } else {
        AccessFilterRewrite::NotApplicable
    }
}

fn simplify_access_filter_for_label(
    filter: &logical::AccessFilter,
    access_label: &ir::NonEmptyString,
) -> AccessFilterRewrite {
    if analysis::predicate_is_tautological_for_label(filter.predicate().as_ref(), access_label) {
        return AccessFilterRewrite::Rewritten(filter.access().clone());
    }
    match analysis::label_scope(filter.predicate().as_ref()) {
        Ok(analysis::LabelScope::Impossible) => {
            AccessFilterRewrite::Rewritten(filter.access().empty_like())
        }
        Ok(analysis::LabelScope::Feasible(analysis::FeasibleLabelScope::Scoped(
            predicate_label,
        ))) if predicate_label != *access_label => {
            AccessFilterRewrite::Rewritten(filter.access().empty_like())
        }
        Ok(analysis::LabelScope::Feasible(
            analysis::FeasibleLabelScope::Scoped(_) | analysis::FeasibleLabelScope::Unscoped,
        ))
        | Err(_) => AccessFilterRewrite::NotApplicable,
    }
}
