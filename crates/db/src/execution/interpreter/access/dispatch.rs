//! Planner-selected access dispatch. Incremental sources share the pull reader;
//! ranking and unordered set preparation retain their existing native primitives.
use super::super::{ExecutionContext, ExecutionValue};
use super::search::SearchReadLimit;
use crate::config::{TextElementType, VectorElementType};
use crate::error::{HelixDbError, Result};
use helix_planner::{exec, properties};

impl ExecutionContext<'_> {
    pub(in crate::execution::interpreter) async fn execute_access(
        &mut self,
        plan: &exec::ExecAccessPlan,
    ) -> Result<ExecutionValue> {
        self.check_execution_deadline()?;
        self.execute_access_cursor(plan).await
    }

    pub(in crate::execution::interpreter) async fn execute_prepared_access(
        &mut self,
        plan: &exec::ExecAccessPlan,
        limit: Option<properties::PositiveUsize>,
    ) -> Result<ExecutionValue> {
        match plan {
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::SecondarySet { set }) => {
                let ids = self.node_secondary_set_ids(set, limit).await?;
                self.verified_node_rows(ids)
            }
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::VectorSearch {
                key,
                index,
                query_vector,
                k,
            }) => {
                let mut results = self
                    .vector_search_results(
                        VectorElementType::Node,
                        &key.label,
                        &key.property,
                        index,
                        query_vector,
                        SearchReadLimit::new(k, limit),
                    )
                    .await?;
                truncate_search_results(&mut results, limit);
                self.node_search_rows(results).await
            }
            exec::ExecAccessPlan::Node(exec::ExecNodeAccessPlan::TextSearch {
                key,
                index,
                query_text,
                k,
            }) => {
                let results = self
                    .text_search_hits(
                        TextElementType::Node,
                        &key.label,
                        &key.property,
                        index,
                        query_text,
                        SearchReadLimit::new(k, limit),
                    )
                    .await?;
                self.node_text_search_rows(results).await
            }
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::SecondarySet { set }) => {
                let ids = self.edge_secondary_set_ids(set, limit).await?;
                self.verified_edge_rows(ids)
            }
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::VectorSearch {
                key,
                index,
                query_vector,
                k,
            }) => {
                let read = self.vector_search_results(
                    VectorElementType::Edge,
                    &key.label,
                    &key.property,
                    index,
                    query_vector,
                    SearchReadLimit::new(k, limit),
                );
                let mut results = read.await?;
                truncate_search_results(&mut results, limit);
                self.edge_search_rows(results).await
            }
            exec::ExecAccessPlan::Edge(exec::ExecEdgeAccessPlan::TextSearch {
                key,
                index,
                query_text,
                k,
            }) => {
                let read = self.text_search_hits(
                    TextElementType::Edge,
                    &key.label,
                    &key.property,
                    index,
                    query_text,
                    SearchReadLimit::new(k, limit),
                );
                let results = read.await?;
                self.edge_text_search_rows(results).await
            }
            exec::ExecAccessPlan::Node(_)
            | exec::ExecAccessPlan::Edge(_)
            | exec::ExecAccessPlan::Limited(_) => Err(HelixDbError::InvariantViolation(
                "incremental source reached prepared access".into(),
            )),
        }
    }
}

fn truncate_search_results(
    results: &mut Vec<crate::search::vector::TypedVectorSearchResult>,
    limit: Option<properties::PositiveUsize>,
) {
    if let Some(limit) = limit {
        results.truncate(limit.get());
    }
}

#[cfg(test)]
mod tests;
