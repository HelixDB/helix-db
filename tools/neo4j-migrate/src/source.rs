//! Reads a Neo4j database over Bolt: schema, id-range snapshots and CDC.
//!
//! Snapshot reads seek each internal id of a range (`NodeByIdSeek`), so a
//! range costs O(range) no matter where it sits, and ranges read in parallel.
//! Internal ids are only a partitioning device: identity is `elementId`.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use anyhow::{bail, Context};
use futures::Stream;
use neo4rs::{query, BoltList, BoltMap, BoltType, ConfigBuilder, Graph, Row};

use crate::model::{Endpoint, NodeRecord, RelRecord};
use crate::value::{convert_map, VectorPolicy};

/// Bolt connection settings.
#[derive(Debug, Clone)]
pub struct SourceConfig {
    pub uri: String,
    pub user: String,
    pub password: String,
    pub database: String,
    pub fetch_size: NonZeroUsize,
    pub max_connections: usize,
}

/// One secondary index or constraint Neo4j has, mirrored after the load.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceIndex {
    Unique {
        label: String,
        property: String,
    },
    Range {
        label: String,
        property: String,
    },
    RelRange {
        rel_type: String,
        property: String,
    },
    Vector {
        label: String,
        property: String,
        dimensions: usize,
        similarity: String,
    },
    Fulltext {
        label: String,
        property: String,
    },
}

/// What the migrator needs to know about the source before it starts.
#[derive(Debug, Clone)]
pub struct SourceSchema {
    pub database_id: String,
    pub edition: String,
    pub version: String,
    pub cdc_mode: Option<String>,
    pub labels: Vec<String>,
    pub rel_types: Vec<String>,
    pub indexes: Vec<SourceIndex>,
}

/// A Neo4j source.
#[derive(Clone)]
pub struct Source {
    graph: Graph,
    config: SourceConfig,
    vectors: VectorPolicy,
}

const NODE_RANGE: &str = "UNWIND range($lo, $hi - 1) AS i MATCH (n) WHERE id(n) = i \
     RETURN i AS iid, elementId(n) AS eid, labels(n) AS labels, properties(n) AS props";

/// Relationships are partitioned by their start node's internal id: every
/// relationship has exactly one start node, and node ids stay dense while
/// relationship ids are sparse 64-bit values in the block store format.
const REL_RANGE: &str = "UNWIND range($lo, $hi - 1) AS i MATCH (s) WHERE id(s) = i \
     MATCH (s)-[r]->(e) \
     RETURN i AS siid, id(e) AS tiid, elementId(r) AS eid, type(r) AS type, elementId(s) AS sid, labels(s) AS sl, \
     elementId(e) AS tid, labels(e) AS tl, properties(r) AS props";

const NODE_RELS: &str = "MATCH (n) WHERE elementId(n) = $eid MATCH (n)-[r]-() \
     WITH r, startNode(r) AS s, endNode(r) AS e \
     RETURN elementId(r) AS eid, type(r) AS type, elementId(s) AS sid, labels(s) AS sl, \
     elementId(e) AS tid, labels(e) AS tl, properties(r) AS props";

fn strings(list: BoltList) -> Vec<String> {
    list.value
        .into_iter()
        .filter_map(|v| {
            let BoltType::String(s) = v else {
                return None;
            };
            Some(s.value)
        })
        .collect()
}

impl Source {
    pub async fn connect(config: SourceConfig, vectors: VectorPolicy) -> anyhow::Result<Self> {
        let bolt = ConfigBuilder::default()
            .uri(config.uri.as_str())
            .user(config.user.as_str())
            .password(config.password.as_str())
            .db(config.database.as_str())
            .fetch_size(config.fetch_size.get())
            .max_connections(config.max_connections)
            .build()?;
        let graph = Graph::connect(bolt)
            .await
            .with_context(|| format!("connecting to neo4j at {}", config.uri))?;
        Ok(Self {
            graph,
            config,
            vectors,
        })
    }

    /// Store every property a Neo4j vector index covers as an f32 vector.
    pub fn force_index_vectors(&mut self, indexes: &[SourceIndex]) {
        for index in indexes {
            let SourceIndex::Vector {
                label, property, ..
            } = index
            else {
                continue;
            };
            self.vectors.force(label.clone(), property.clone());
        }
    }

    /// Convert float lists by `vectors` from now on (the checkpoint's policy).
    pub fn set_vectors(&mut self, vectors: VectorPolicy) {
        self.vectors = vectors;
    }

    /// Whether the source database is read-only on every server that hosts
    /// it: the cutover state (`ALTER DATABASE .. SET ACCESS READ ONLY`).
    pub async fn read_only(&self) -> anyhow::Result<bool> {
        let rows = self
            .rows(
                query("SHOW DATABASES YIELD name, access WHERE name = $db RETURN access")
                    .param("db", self.config.database.clone()),
            )
            .await?;
        Ok(!rows.is_empty()
            && rows
                .iter()
                .all(|row| row.get::<String>("access").is_ok_and(|a| a == "read-only")))
    }

    async fn rows(&self, q: neo4rs::Query) -> anyhow::Result<Vec<Row>> {
        let mut stream = self.graph.execute(q).await?;
        let mut rows = Vec::new();
        while let Some(row) = stream.next().await? {
            rows.push(row);
        }
        Ok(rows)
    }

    async fn one<T: serde::de::DeserializeOwned>(
        &self,
        cypher: &str,
        column: &str,
    ) -> anyhow::Result<T> {
        let rows = self.rows(query(cypher)).await?;
        let Some(row) = rows.first() else {
            bail!("`{cypher}` returned no rows");
        };
        Ok(row.get::<T>(column)?)
    }

    /// Discover what to migrate and how CDC is configured.
    pub async fn discover(&self) -> anyhow::Result<SourceSchema> {
        let database_id: String = self.one("CALL db.info() YIELD id RETURN id", "id").await?;
        let components = self
            .rows(query(
                "CALL dbms.components() YIELD name, versions, edition RETURN versions[0] AS version, edition",
            ))
            .await?;
        let (version, edition) = components
            .first()
            .map(|row| {
                (
                    row.get::<String>("version").unwrap_or_default(),
                    row.get::<String>("edition").unwrap_or_default(),
                )
            })
            .unwrap_or_default();
        let cdc_mode = self
            .rows(
                query(
                    "SHOW DATABASES YIELD name, options WHERE name = $db \
                     RETURN options.txLogEnrichment AS mode",
                )
                .param("db", self.config.database.clone()),
            )
            .await
            .ok()
            .and_then(|rows| rows.first().and_then(|r| r.get::<String>("mode").ok()));
        let labels = strings(
            self.one(
                "CALL db.labels() YIELD label RETURN collect(label) AS l",
                "l",
            )
            .await?,
        );
        let rel_types = strings(
            self.one(
                "CALL db.relationshipTypes() YIELD relationshipType RETURN collect(relationshipType) AS t",
                "t",
            )
            .await?,
        );
        Ok(SourceSchema {
            database_id,
            edition,
            version,
            cdc_mode,
            labels,
            rel_types,
            indexes: self.indexes().await?,
        })
    }

    /// Read source definitions again after a long snapshot or index wait.
    pub(crate) async fn indexes(&self) -> anyhow::Result<Vec<SourceIndex>> {
        let unique: Vec<SourceIndex> = self
            .rows(query(
                "SHOW CONSTRAINTS YIELD type, entityType, labelsOrTypes, properties \
                 WHERE type IN ['UNIQUENESS', 'NODE_KEY'] AND entityType = 'NODE' AND size(properties) = 1 \
                 RETURN labelsOrTypes[0] AS label, properties[0] AS property",
            ))
            .await?
            .iter()
            .filter_map(|row| {
                Some(SourceIndex::Unique {
                    label: row.get("label").ok()?,
                    property: row.get("property").ok()?,
                })
            })
            .collect();
        let rows = self
            .rows(query(
                "SHOW INDEXES YIELD type, entityType, labelsOrTypes, properties, owningConstraint, options \
                 WHERE owningConstraint IS NULL AND type IN ['RANGE', 'VECTOR', 'FULLTEXT'] \
                 RETURN type, entityType, labelsOrTypes, properties, \
                 options.indexConfig.`vector.dimensions` AS dims, \
                 options.indexConfig.`vector.similarity_function` AS sim",
            ))
            .await?;
        let mut indexes = unique;
        for row in &rows {
            let kind: String = row.get("type")?;
            let entity: String = row.get("entityType")?;
            let targets: Vec<String> = row.get("labelsOrTypes")?;
            let properties: Vec<String> = row.get("properties")?;
            match (kind.as_str(), entity.as_str()) {
                ("RANGE", "NODE") if properties.len() == 1 => {
                    indexes.extend(targets.iter().map(|label| SourceIndex::Range {
                        label: label.clone(),
                        property: properties[0].clone(),
                    }));
                }
                ("RANGE", "RELATIONSHIP") if properties.len() == 1 => {
                    indexes.extend(targets.iter().map(|rel_type| SourceIndex::RelRange {
                        rel_type: rel_type.clone(),
                        property: properties[0].clone(),
                    }));
                }
                ("VECTOR", "NODE") => {
                    let dims: Option<i64> = row.get("dims").ok();
                    let sim: Option<String> = row.get("sim").ok();
                    let Some(dims) = dims else { continue };
                    indexes.extend(targets.iter().map(|label| {
                        SourceIndex::Vector {
                            label: label.clone(),
                            property: properties[0].clone(),
                            dimensions: dims as usize,
                            similarity: sim
                                .clone()
                                .unwrap_or_else(|| "cosine".into())
                                .to_lowercase(),
                        }
                    }));
                }
                ("FULLTEXT", "NODE") => {
                    indexes.extend(targets.iter().flat_map(|label| {
                        properties
                            .iter()
                            .map(move |property| SourceIndex::Fulltext {
                                label: label.clone(),
                                property: property.clone(),
                            })
                    }));
                }
                _ => tracing::warn!(%kind, %entity, ?targets, ?properties, "index not mirrored"),
            }
        }
        Ok(indexes)
    }

    fn node_from_row(&self, row: &Row) -> anyhow::Result<NodeRecord> {
        let props: BoltMap = row.get("props")?;
        let labels = strings(row.get("labels")?);
        let element_id: String = row.get("eid")?;
        let properties = convert_map(
            &labels,
            props.value.iter().map(|(k, v)| (k.value.as_str(), v)),
            &self.vectors,
        )
        .with_context(|| format!("node {element_id}"))?;
        Ok(NodeRecord {
            element_id,
            labels,
            properties,
        })
    }

    fn rel_from_row(&self, row: &Row) -> anyhow::Result<RelRecord> {
        let props: BoltMap = row.get("props")?;
        Ok(RelRecord {
            element_id: row.get("eid")?,
            rel_type: row.get("type")?,
            start: Endpoint {
                element_id: row.get("sid")?,
                labels: strings(row.get("sl")?),
            },
            end: Endpoint {
                element_id: row.get("tid")?,
                labels: strings(row.get("tl")?),
            },
            properties: convert_map(
                &[],
                props.value.iter().map(|(k, v)| (k.value.as_str(), v)),
                &self.vectors,
            )?,
        })
    }

    /// Stream the nodes whose internal id is in `[lo, hi)`, each with that id.
    pub async fn node_range(
        &self,
        lo: u64,
        hi: u64,
    ) -> anyhow::Result<impl Stream<Item = anyhow::Result<(u64, NodeRecord)>> + use<>> {
        let stream = self
            .graph
            .execute(
                query(NODE_RANGE)
                    .param("lo", lo as i64)
                    .param("hi", hi as i64),
            )
            .await?;
        let this = self.clone();
        Ok(futures::stream::try_unfold(stream, move |mut stream| {
            let this = this.clone();
            async move {
                match stream.next().await? {
                    Some(row) => {
                        let iid = row.get::<i64>("iid")? as u64;
                        Ok(Some(((iid, this.node_from_row(&row)?), stream)))
                    }
                    None => Ok(None),
                }
            }
        }))
    }

    /// Stream the relationships whose start node's internal id is in `[lo, hi)`,
    /// each with the internal ids of its start and end nodes.
    pub async fn rel_range(
        &self,
        lo: u64,
        hi: u64,
    ) -> anyhow::Result<impl Stream<Item = anyhow::Result<(RelRecord, [u64; 2])>> + use<>> {
        let stream = self
            .graph
            .execute(
                query(REL_RANGE)
                    .param("lo", lo as i64)
                    .param("hi", hi as i64),
            )
            .await?;
        let this = self.clone();
        Ok(futures::stream::try_unfold(stream, move |mut stream| {
            let this = this.clone();
            async move {
                match stream.next().await? {
                    Some(row) => {
                        let ends = [
                            row.get::<i64>("siid")? as u64,
                            row.get::<i64>("tiid")? as u64,
                        ];
                        Ok(Some(((this.rel_from_row(&row)?, ends), stream)))
                    }
                    None => Ok(None),
                }
            }
        }))
    }

    /// Every relationship touching a node, as it is now.
    pub async fn node_relationships(&self, element_id: &str) -> anyhow::Result<Vec<RelRecord>> {
        self.rows(query(NODE_RELS).param("eid", element_id.to_string()))
            .await?
            .iter()
            .map(|row| self.rel_from_row(row))
            .collect()
    }

    /// Highest internal node id + 1 (0 when empty). Read it only after
    /// capturing the CDC start cursor: a node created between the two reads
    /// must be either inside the ranges or replayed.
    pub async fn node_id_end(&self) -> anyhow::Result<u64> {
        let max: Option<i64> = self.one("MATCH (n) RETURN max(id(n)) AS m", "m").await?;
        Ok(max.map_or(0, |m| m as u64 + 1))
    }

    /// The current CDC cursor.
    pub async fn cdc_current(&self) -> anyhow::Result<String> {
        self.one("CALL db.cdc.current() YIELD id RETURN id", "id")
            .await
    }

    /// The oldest CDC cursor still retained.
    pub async fn cdc_earliest(&self) -> anyhow::Result<String> {
        self.one("CALL db.cdc.earliest() YIELD id RETURN id", "id")
            .await
    }

    /// Stream raw CDC rows after `from` (exclusive), up to the current position.
    pub async fn cdc_query(
        &self,
        from: &str,
    ) -> anyhow::Result<impl futures::Stream<Item = Result<Row, neo4rs::Error>> + use<>> {
        let rows = self
            .graph
            .execute(
                query(
                    "CALL db.cdc.query($from, []) YIELD id, txId, seq, event \
                     RETURN id, txId, seq, event",
                )
                .param("from", from.to_string()),
            )
            .await?
            .into_stream();
        Ok(futures::TryStreamExt::into_stream(rows))
    }

    /// Node counts per label set (`labels(n)` sorted), for verification.
    pub async fn node_counts(&self) -> anyhow::Result<Vec<(Vec<String>, u64)>> {
        self.rows(query(
            "MATCH (n) WITH labels(n) AS l RETURN l, count(*) AS c",
        ))
        .await?
        .iter()
        .map(|row| {
            let mut labels = strings(row.get("l")?);
            labels.sort();
            Ok((labels, row.get::<i64>("c")? as u64))
        })
        .collect()
    }

    /// Relationship counts per type, for verification.
    pub async fn rel_counts(&self) -> anyhow::Result<BTreeMap<String, u64>> {
        self.rows(query("MATCH ()-[r]->() RETURN type(r) AS t, count(*) AS c"))
            .await?
            .iter()
            .map(|row| Ok((row.get::<String>("t")?, row.get::<i64>("c")? as u64)))
            .collect()
    }

    /// Nodes at these internal ids (missing ids are skipped), for verification.
    pub async fn nodes_at(&self, ids: Vec<i64>) -> anyhow::Result<Vec<NodeRecord>> {
        self.rows(
            query(
                "UNWIND $ids AS i MATCH (n) WHERE id(n) = i \
                 RETURN elementId(n) AS eid, labels(n) AS labels, properties(n) AS props",
            )
            .param("ids", ids),
        )
        .await?
        .iter()
        .map(|row| self.node_from_row(row))
        .collect()
    }

    /// Every outgoing relationship of the nodes at these internal ids, for
    /// full verification.
    pub async fn all_rels_from(&self, ids: Vec<i64>) -> anyhow::Result<Vec<RelRecord>> {
        self.rows(
            query(
                "UNWIND $ids AS i MATCH (s) WHERE id(s) = i MATCH (s)-[r]->(e) \
                 RETURN elementId(r) AS eid, type(r) AS type, elementId(s) AS sid, labels(s) AS sl, \
                 elementId(e) AS tid, labels(e) AS tl, properties(r) AS props",
            )
            .param("ids", ids),
        )
        .await?
        .iter()
        .map(|row| self.rel_from_row(row))
        .collect()
    }

    /// Number of CDC events after `cursor`, counting at most `cap`.
    pub async fn cdc_pending(&self, cursor: &str, cap: u64) -> anyhow::Result<u64> {
        let stream = self.cdc_query(cursor).await?;
        futures::pin_mut!(stream);
        let mut count = 0;
        while count < cap
            && futures::TryStreamExt::try_next(&mut stream)
                .await?
                .is_some()
        {
            count += 1;
        }
        Ok(count)
    }

    /// Up to two outgoing relationships of each node at these internal ids,
    /// for verification.
    pub async fn rels_from(&self, ids: Vec<i64>) -> anyhow::Result<Vec<RelRecord>> {
        self.rows(
            query(
                "UNWIND $ids AS i MATCH (s) WHERE id(s) = i \
                 CALL { WITH s MATCH (s)-[r]->(e) RETURN r, e LIMIT 2 } \
                 RETURN elementId(r) AS eid, type(r) AS type, elementId(s) AS sid, labels(s) AS sl, \
                 elementId(e) AS tid, labels(e) AS tl, properties(r) AS props",
            )
            .param("ids", ids),
        )
        .await?
        .iter()
        .map(|row| self.rel_from_row(row))
        .collect()
    }

    pub fn vectors(&self) -> &VectorPolicy {
        &self.vectors
    }
}
