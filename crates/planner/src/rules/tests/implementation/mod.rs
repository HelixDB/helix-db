use super::*;

mod barrier;
mod membership;
mod pipeline;
mod root;
mod source_index;
mod sources;
mod stream;
mod stream_composition;

/// The implementation rules of every expression kind the required
/// stream-filter rewrites (membership and source index) match.
fn implementation_rules() -> [Box<dyn optimizer::OptimizerRule>; 8] {
    [
        Box::new(AccessFilterImplementationRule::default()),
        Box::new(AccessPipelineImplementationRule::default()),
        Box::new(RootPipelineImplementationRule::default()),
        Box::new(StreamReservedImplementationRule::default()),
        Box::new(StreamCardinalityImplementationRule::default()),
        Box::new(StreamProjectImplementationRule::default()),
        Box::new(StreamAggregateImplementationRule::default()),
        Box::new(StreamVariableWriteImplementationRule::default()),
    ]
}

fn is_physical(result: &optimizer::RuleResult) -> bool {
    matches!(
        result,
        optimizer::RuleResult::Applied(optimizer::RuleEffect::Physical(_))
    )
}
