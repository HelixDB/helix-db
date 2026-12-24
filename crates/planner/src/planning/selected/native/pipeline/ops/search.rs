//! Downstream search pipeline recognition.

use helix_ast::traversal::AstNode;

use super::contract::{NativePipelineOp, NativePipelineOpMatch};
use crate::planning::selected::native::parameter_specialization;
use crate::{context, error, ir, logical, planning};

pub(super) fn pipeline_op_from_ast<'a>(
    ctx: &context::PlannerContext,
    root: &'a AstNode,
) -> Result<NativePipelineOpMatch<'a>, error::PlannerError> {
    Ok(match root {
        AstNode::TextSearchNodesWithin {
            input,
            label,
            property,
            tenant_value,
            query_text,
            k,
        } => {
            let tenant_value =
                parameter_specialization::search_tenant_value(ctx, tenant_value.as_ref())?;
            let search = planning::search::node_text_search(
                &ctx.indexes,
                label,
                property,
                tenant_value.as_ref(),
                query_text,
                k,
            )?;
            let ir::NodeAccessPlan::TextSearch {
                key,
                index,
                query_text,
                k,
            } = search.plan
            else {
                unreachable!("node text-search builder returned another access family")
            };
            NativePipelineOpMatch::Op(NativePipelineOp::new(
                input,
                logical::StreamPipelineOp::TextSearch {
                    plan: Box::new(ir::RestrictedTextSearchPlan::Nodes {
                        key,
                        index,
                        query_text,
                        k,
                    }),
                },
            ))
        }
        AstNode::TextSearchEdgesWithin {
            input,
            label,
            property,
            tenant_value,
            query_text,
            k,
        } => {
            let tenant_value =
                parameter_specialization::search_tenant_value(ctx, tenant_value.as_ref())?;
            let search = planning::search::edge_text_search(
                &ctx.indexes,
                label,
                property,
                tenant_value.as_ref(),
                query_text,
                k,
            )?;
            let ir::EdgeAccessPlan::TextSearch {
                key,
                index,
                query_text,
                k,
            } = search.plan
            else {
                unreachable!("edge text-search builder returned another access family")
            };
            NativePipelineOpMatch::Op(NativePipelineOp::new(
                input,
                logical::StreamPipelineOp::TextSearch {
                    plan: Box::new(ir::RestrictedTextSearchPlan::Edges {
                        key,
                        index,
                        query_text,
                        k,
                    }),
                },
            ))
        }
        AstNode::VectorSearchNodesWithin {
            input,
            label,
            property,
            tenant_value,
            query_vector,
            k,
        } => {
            let tenant_value =
                parameter_specialization::search_tenant_value(ctx, tenant_value.as_ref())?;
            let search = planning::search::node_vector_search(
                &ctx.indexes,
                label,
                property,
                tenant_value.as_ref(),
                query_vector,
                k,
            )?;
            let ir::NodeAccessPlan::VectorSearch {
                key,
                index,
                query_vector,
                k,
            } = search.plan
            else {
                unreachable!("node vector-search builder returned another access family")
            };
            NativePipelineOpMatch::Op(NativePipelineOp::new(
                input,
                logical::StreamPipelineOp::VectorSearch {
                    plan: Box::new(ir::RestrictedVectorSearchPlan::Nodes {
                        key,
                        index,
                        query_vector,
                        k,
                    }),
                },
            ))
        }
        AstNode::VectorSearchEdgesWithin {
            input,
            label,
            property,
            tenant_value,
            query_vector,
            k,
        } => {
            let tenant_value =
                parameter_specialization::search_tenant_value(ctx, tenant_value.as_ref())?;
            let search = planning::search::edge_vector_search(
                &ctx.indexes,
                label,
                property,
                tenant_value.as_ref(),
                query_vector,
                k,
            )?;
            let ir::EdgeAccessPlan::VectorSearch {
                key,
                index,
                query_vector,
                k,
            } = search.plan
            else {
                unreachable!("edge vector-search builder returned another access family")
            };
            NativePipelineOpMatch::Op(NativePipelineOp::new(
                input,
                logical::StreamPipelineOp::VectorSearch {
                    plan: Box::new(ir::RestrictedVectorSearchPlan::Edges {
                        key,
                        index,
                        query_vector,
                        k,
                    }),
                },
            ))
        }
        AstNode::HybridSearchNodesWithin {
            input,
            label,
            tenant_value,
            vector,
            text,
            rrf_k,
            limit,
        } => {
            let tenant_value =
                parameter_specialization::search_tenant_value(ctx, tenant_value.as_ref())?;
            NativePipelineOpMatch::Op(NativePipelineOp::new(
                input,
                logical::StreamPipelineOp::HybridSearch {
                    plan: Box::new(ir::RestrictedHybridSearchPlan::Nodes(
                        planning::search::node_hybrid_search(
                            &ctx.indexes,
                            planning::search::HybridSearchAst {
                                label,
                                tenant_value: tenant_value.as_ref(),
                                vector,
                                text,
                                rrf_k: *rrf_k,
                                limit,
                            },
                        )?,
                    )),
                },
            ))
        }
        AstNode::HybridSearchEdgesWithin {
            input,
            label,
            tenant_value,
            vector,
            text,
            rrf_k,
            limit,
        } => {
            let tenant_value =
                parameter_specialization::search_tenant_value(ctx, tenant_value.as_ref())?;
            NativePipelineOpMatch::Op(NativePipelineOp::new(
                input,
                logical::StreamPipelineOp::HybridSearch {
                    plan: Box::new(ir::RestrictedHybridSearchPlan::Edges(
                        planning::search::edge_hybrid_search(
                            &ctx.indexes,
                            planning::search::HybridSearchAst {
                                label,
                                tenant_value: tenant_value.as_ref(),
                                vector,
                                text,
                                rrf_k: *rrf_k,
                                limit,
                            },
                        )?,
                    )),
                },
            ))
        }
        _ => NativePipelineOpMatch::NotThisFamily,
    })
}
