//! The role graph as the query plug-in reads it: raw role assignments and
//! raw relationship edges, each a `{subject, predicate, object}` triple.
//! The plug-in derives roles itself from these edges, so nothing derived
//! is stored or answered here.
//!
//! How the stored rows map to triples:
//!
//! - An `assigned` edge runs from an actor to an instance and its relation
//!   key is the role. The target `[__tenant, KEY]` makes it a tenant role,
//!   any other `[TYPE, KEY]` a role on a resource instance.
//! - A `related` edge runs from the related (parent) instance to the
//!   instance it relates to, and its relation key is the relation.
//! - A `related` edge with a `[__tenant, KEY]` instance on either side
//!   places the other instance in that tenant. It is answered as the
//!   `tenant` of the triple ends, never as a relationship.
//! - Only live facts count: an edge whose actor, instance or tenant is
//!   unknown or deleted gives nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use async_trait::async_trait;
use edge_store::relations::RelationEndpoint;
use edge_store::{EdgeStore, FactKind, RelationTriple};
use serde_json::{json, Value};

use crate::wire::TriplesQuery;
use crate::Limits;

/// The type of the tenant instances.
pub(crate) const TENANT_TYPE: &str = "__tenant";

/// The type of the users. The policy asks for `__user:KEY` and strips
/// exactly that prefix from the users it gets back.
pub(crate) const USER_TYPE: &str = "__user";

/// Why a graph read gave no answer. Never an empty answer: the plug-in
/// reads an empty answer as "no roles".
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadError {
    /// The store did not answer a read.
    Store(String),
    /// The deadline of the request passed.
    Deadline,
    /// The answer grew past the limit of the request.
    TooLarge,
}

/// The store reads the triples are built from.
#[async_trait]
pub(crate) trait GraphReads: Send + Sync {
    /// Whether the fact is stored and not deleted; `None` when no row,
    /// not even a deleted one, exists.
    async fn alive(&self, kind: FactKind, id: &[String]) -> Result<Option<bool>, String>;
    async fn assigned_from(&self, actor: &str) -> Result<Vec<RelationTriple>, String>;
    async fn assigned_to(&self, instance: &[String]) -> Result<Vec<RelationTriple>, String>;
    async fn related_touching(&self, instance: &[String]) -> Result<Vec<RelationTriple>, String>;
}

fn endpoint(kind: &str, id: &[String]) -> RelationEndpoint {
    RelationEndpoint {
        kind: kind.to_string(),
        id: id.to_vec(),
    }
}

#[async_trait]
impl GraphReads for EdgeStore {
    async fn alive(&self, kind: FactKind, id: &[String]) -> Result<Option<bool>, String> {
        let row = self.fact(kind, id).await.map_err(|e| e.to_string())?;
        Ok(row.map(|row| !row.is_deleted))
    }

    async fn assigned_from(&self, actor: &str) -> Result<Vec<RelationTriple>, String> {
        EdgeStore::assigned_from(self, &endpoint("actor", &[actor.to_string()]))
            .await
            .map_err(|e| e.to_string())
    }

    async fn assigned_to(&self, instance: &[String]) -> Result<Vec<RelationTriple>, String> {
        EdgeStore::assigned_to(self, &endpoint("instance", instance))
            .await
            .map_err(|e| e.to_string())
    }

    async fn related_touching(&self, instance: &[String]) -> Result<Vec<RelationTriple>, String> {
        EdgeStore::related_touching(self, &endpoint("instance", instance))
            .await
            .map_err(|e| e.to_string())
    }
}

/// One live instance as the triples name it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Node {
    tenant: Option<String>,
    /// The relationship edges that touch the node, tenant edges left out.
    edges: Vec<RelationTriple>,
}

/// One answer under construction: the reads made so far, cached per
/// record, and the size of the triples collected.
struct Collector<'a> {
    reads: &'a dyn GraphReads,
    query: &'a TriplesQuery,
    limits: Limits,
    nodes: HashMap<Vec<String>, Option<Node>>,
    /// Keyed by their text, which keeps the answer sorted and free of
    /// repetitions.
    assignments: BTreeMap<String, Assignment>,
    relationships: BTreeMap<String, Relationship>,
    bytes: usize,
}

struct Assignment {
    object: Vec<String>,
    triple: Value,
}

struct Relationship {
    subject: Vec<String>,
    object: Vec<String>,
    triple: Value,
}

/// The triples behind the roles of one actor: its live assignments, and
/// every relationship edge that leads from an assigned instance to the
/// instances below it. A tenant role starts no walk.
pub(crate) async fn actor_triples(
    reads: &dyn GraphReads,
    actor: &str,
    query: &TriplesQuery,
    limits: Limits,
) -> Result<Value, ReadError> {
    let mut answer = Collector::new(reads, query, limits);
    if !answer
        .fact_alive(FactKind::Actor, &[actor.to_string()])
        .await?
    {
        return Ok(answer.finish());
    }
    let mut queue = VecDeque::new();
    limits.check()?;
    for edge in reads.assigned_from(actor).await.map_err(ReadError::Store)? {
        if answer.add_assignment(actor, &edge).await? && !is_tenant(&edge.target) {
            queue.push_back(edge.target);
        }
    }
    let mut seen: BTreeSet<Vec<String>> = queue.iter().cloned().collect();
    while let Some(id) = queue.pop_front() {
        let Some(node) = answer.node(&id).await? else {
            continue;
        };
        for edge in node.edges.iter().filter(|edge| edge.source == id) {
            if answer.add_relationship(edge).await? && seen.insert(edge.target.clone()) {
                queue.push_back(edge.target.clone());
            }
        }
    }
    answer.keep_what_leads_to_the_asked_instances();
    Ok(answer.finish())
}

/// The triples behind the users of one instance: the live assignments on
/// the instance and on every instance above it, and the relationship
/// edges that lead down to it.
pub(crate) async fn instance_triples(
    reads: &dyn GraphReads,
    instance: &[String],
    query: &TriplesQuery,
    limits: Limits,
) -> Result<Value, ReadError> {
    let mut answer = Collector::new(reads, query, limits);
    let mut queue = VecDeque::from([instance.to_vec()]);
    let mut seen = BTreeSet::from([instance.to_vec()]);
    while let Some(id) = queue.pop_front() {
        let Some(node) = answer.node(&id).await? else {
            continue;
        };
        limits.check()?;
        for edge in reads.assigned_to(&id).await.map_err(ReadError::Store)? {
            if let [actor] = edge.source.as_slice() {
                if answer.fact_alive(FactKind::Actor, &edge.source).await? {
                    answer.add_assignment(actor, &edge).await?;
                }
            }
        }
        for edge in node.edges.iter().filter(|edge| edge.target == id) {
            if answer.add_relationship(edge).await? && seen.insert(edge.source.clone()) {
                queue.push_back(edge.source.clone());
            }
        }
    }
    answer.keep_what_leads_to_the_asked_instances();
    Ok(answer.finish())
}

impl<'a> Collector<'a> {
    fn new(reads: &'a dyn GraphReads, query: &'a TriplesQuery, limits: Limits) -> Self {
        Self {
            reads,
            query,
            limits,
            nodes: HashMap::new(),
            assignments: BTreeMap::new(),
            relationships: BTreeMap::new(),
            bytes: 0,
        }
    }

    async fn fact_alive(&self, kind: FactKind, id: &[String]) -> Result<bool, ReadError> {
        self.limits.check()?;
        let alive = self.reads.alive(kind, id).await.map_err(ReadError::Store)?;
        Ok(alive == Some(true))
    }

    /// The live instance behind an id, or `None` when it is unknown,
    /// deleted, in a deleted tenant, or outside the asked tenants.
    async fn node(&mut self, id: &[String]) -> Result<Option<Node>, ReadError> {
        if let Some(known) = self.nodes.get(id) {
            return Ok(known.clone());
        }
        let node = self.read_node(id).await?.filter(|node| {
            self.query.tenants.is_empty()
                || node
                    .tenant
                    .as_ref()
                    .is_some_and(|tenant| self.query.tenants.contains(tenant))
        });
        self.nodes.insert(id.to_vec(), node.clone());
        Ok(node)
    }

    async fn read_node(&self, id: &[String]) -> Result<Option<Node>, ReadError> {
        let [kind, key] = id else {
            return Ok(None);
        };
        if !self.fact_alive(FactKind::Instance, id).await? {
            return Ok(None);
        }
        if kind == TENANT_TYPE {
            return Ok(Some(Node {
                tenant: Some(key.clone()),
                edges: Vec::new(),
            }));
        }
        self.limits.check()?;
        let touching = self
            .reads
            .related_touching(id)
            .await
            .map_err(ReadError::Store)?;
        let (tenant_edges, edges): (Vec<_>, Vec<_>) = touching
            .into_iter()
            .partition(|edge| is_tenant(&edge.source) || is_tenant(&edge.target));
        let tenants: BTreeSet<&Vec<String>> = tenant_edges
            .iter()
            .map(|edge| {
                if is_tenant(&edge.source) {
                    &edge.source
                } else {
                    &edge.target
                }
            })
            .collect();
        let mut tenant = None;
        for tenant_id in &tenants {
            if !self.fact_alive(FactKind::Instance, tenant_id).await? {
                return Ok(None);
            }
            tenant = tenant_id.get(1).cloned();
        }
        // An instance belongs to one tenant; with two on record neither
        // can be vouched for.
        if tenants.len() > 1 {
            return Ok(None);
        }
        Ok(Some(Node { tenant, edges }))
    }

    /// Adds one role assignment; false when its object gives no triple.
    async fn add_assignment(
        &mut self,
        actor: &str,
        edge: &RelationTriple,
    ) -> Result<bool, ReadError> {
        let Some(node) = self.node(&edge.target).await? else {
            return Ok(false);
        };
        let roles = &self.query.roles;
        if is_tenant(&edge.target) && !roles.is_empty() && !roles.contains(&edge.key) {
            return Ok(false);
        }
        let triple = json!({
            "subject": end(USER_TYPE, actor, node.tenant.as_ref()),
            "predicate": {"id": edge.key, "type": "role"},
            "object": end(&edge.target[0], &edge.target[1], node.tenant.as_ref()),
        });
        let text = self.count(&triple)?;
        let object = edge.target.clone();
        self.assignments.insert(text, Assignment { object, triple });
        Ok(true)
    }

    /// Adds one relationship edge; false when an end gives no triple.
    async fn add_relationship(&mut self, edge: &RelationTriple) -> Result<bool, ReadError> {
        let (Some(source), Some(target)) = (
            self.node(&edge.source).await?,
            self.node(&edge.target).await?,
        ) else {
            return Ok(false);
        };
        let triple = json!({
            "subject": end(&edge.source[0], &edge.source[1], source.tenant.as_ref()),
            "predicate": {"id": edge.key, "type": "relation"},
            "object": end(&edge.target[0], &edge.target[1], target.tenant.as_ref()),
        });
        let text = self.count(&triple)?;
        self.relationships.insert(
            text,
            Relationship {
                subject: edge.source.clone(),
                object: edge.target.clone(),
                triple,
            },
        );
        Ok(true)
    }

    fn count(&mut self, triple: &Value) -> Result<String, ReadError> {
        let text = triple.to_string();
        self.bytes += text.len();
        if self.bytes > self.limits.max_response_bytes {
            return Err(ReadError::TooLarge);
        }
        Ok(text)
    }

    /// Applies the `resources` and `resource_instances` filters. They name
    /// the instances the caller wants roles on, and a role there may come
    /// from an instance of another type above it, so a triple stays when
    /// its object is asked for or leads to one that is.
    fn keep_what_leads_to_the_asked_instances(&mut self) {
        let query = self.query;
        if query.resources.is_empty() && query.resource_instances.is_empty() {
            return;
        }
        let asked = |id: &[String]| {
            (query.resources.is_empty() || query.resources.contains(&id[0]))
                && (query.resource_instances.is_empty()
                    || query.resource_instances.contains(&id.join(":")))
        };
        let mut above: HashMap<&[String], Vec<&[String]>> = HashMap::new();
        let mut keep: BTreeSet<Vec<String>> = BTreeSet::new();
        for edge in self.relationships.values() {
            above.entry(&edge.object).or_default().push(&edge.subject);
            keep.extend(
                [&edge.subject, &edge.object]
                    .into_iter()
                    .filter(|id| asked(id))
                    .cloned(),
            );
        }
        keep.extend(
            self.assignments
                .values()
                .map(|assignment| &assignment.object)
                .filter(|id| asked(id))
                .cloned(),
        );
        let mut queue: Vec<Vec<String>> = keep.iter().cloned().collect();
        while let Some(id) = queue.pop() {
            for subject in above.get(id.as_slice()).into_iter().flatten() {
                if keep.insert(subject.to_vec()) {
                    queue.push(subject.to_vec());
                }
            }
        }
        self.assignments
            .retain(|_, assignment| keep.contains(&assignment.object));
        self.relationships
            .retain(|_, edge| keep.contains(&edge.object));
    }

    fn finish(self) -> Value {
        let assignments: Vec<Value> = self.assignments.into_values().map(|a| a.triple).collect();
        let relationships: Vec<Value> =
            self.relationships.into_values().map(|r| r.triple).collect();
        json!({"assignments": assignments, "relationships": relationships})
    }
}

fn is_tenant(id: &[String]) -> bool {
    id.first().map(String::as_str) == Some(TENANT_TYPE)
}

/// One end of a triple. The tenant is left out when the store does not
/// know it, never guessed.
fn end(kind: &str, id: &str, tenant: Option<&String>) -> Value {
    let mut end = json!({"id": id, "type": kind});
    if let Some(tenant) = tenant {
        end["tenant"] = json!(tenant);
    }
    end
}

#[cfg(test)]
#[path = "triples_tests.rs"]
mod tests;
