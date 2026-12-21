//! Planner-owned optimizer coverage checklist for semantic lowering helpers
//! that still exist outside Cascades rules.

mod batch_budget;
mod batch_controls;
mod chosen_plans;
mod control_flow;
mod empty_sources;
mod filter_hoisting;
mod grep;
mod hybrid_search;
mod id_point_reads;
mod index_membership;
mod index_served_sources;
mod matches;
mod mutation_ddl;
mod parameter_specialization;
mod predicate_limits;
mod repeat_frontier;
mod runtime_feedback;
mod search_domain;
mod search_limits;
mod substring;
mod terminal_roots;

mod order_through_dedup;
mod ordered_range;
mod range_driver;
mod same_key_ranges;
mod selective_equality;
mod unique_driver;
mod unique_edge_driver;
mod unread_variables;
