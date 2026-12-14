//! Delivered properties for selected root-stream inputs and reserved terminals.

use super::super::*;
use super::access;

pub(in crate::exec::selected::lowering) fn selected_root_stream_input_delivered_properties(
    input: &SelectedRootStreamInput,
) -> properties::DeliveredProperties {
    match input {
        SelectedRootStreamInput::Access(access) => {
            access::selected_access_stream_delivered_properties(access)
        }
        SelectedRootStreamInput::VariableSource(_) => properties::DeliveredProperties::default(),
        SelectedRootStreamInput::Mutation(root) => root.alternative().delivered().clone(),
        SelectedRootStreamInput::Branch(root) => root.alternative().delivered().clone(),
        SelectedRootStreamInput::Repeat(root) => root.alternative().delivered().clone(),
        SelectedRootStreamInput::Pipeline(root) => root.alternative().delivered().clone(),
        SelectedRootStreamInput::Terminal(root) => root.alternative().delivered().clone(),
        SelectedRootStreamInput::Count(root) => root.alternative().delivered().clone(),
    }
}
