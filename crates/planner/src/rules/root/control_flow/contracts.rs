//! Root control-flow delivered-property contracts.

use crate::properties;

pub(super) fn control_flow_delivered() -> properties::DeliveredProperties {
    properties::DeliveredProperties {
        materialization: properties::Materialization::Materialized,
        effect: properties::EffectKind::Barrier,
        ..properties::DeliveredProperties::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_flow_delivered_is_materialized_barrier() {
        let delivered = control_flow_delivered();

        assert_eq!(
            delivered.materialization,
            properties::Materialization::Materialized
        );
        assert_eq!(delivered.effect, properties::EffectKind::Barrier);
    }
}
