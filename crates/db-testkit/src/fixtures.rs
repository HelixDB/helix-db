//! Query-adapter contract boundary.

use async_trait::async_trait;

use crate::Result;

/// Shared request corpus adapter for embedded, service, and transport parity.
#[async_trait]
pub trait QueryCorpusAdapter: Send {
    /// Executes one public query request and returns its JSON response.
    async fn execute_query(
        &mut self,
        request: helix_ast::query::QueryRequest,
    ) -> Result<serde_json::Value>;

    /// Closes owned runtime resources and joins background work.
    async fn close(&mut self) -> Result<()>;
}
