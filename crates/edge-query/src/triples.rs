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
//!   places the other instance in that tenant, which is answered as the
//!   `tenant` of the triple ends. It is a relationship like any other as
//!   well: a policy may derive a role on an instance from a role in its
//!   tenant.
//! - Only live facts count: an edge whose actor, instance or tenant is
//!   unknown or deleted gives nothing.
//! - A relationship stays inside one tenant. The plug-in derives a role
//!   along every edge it gets and does not compare the tenants of the two
//!   ends, so an edge that leaves a tenant, or that leads to an instance
//!   whose tenant is not on record, is not answered.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use async_trait::async_trait;
use edge_store::triples::{EdgeEnd, GraphSnapshot};
use edge_store::{EdgeStore, FactKind, RelationKind, RelationTriple};
use serde_json::{json, Value};

use crate::wire::TriplesQuery;
use crate::Limits;

/// The type of the tenant instances.
pub(crate) const TENANT_TYPE: &str = "__tenant";

/// The type of the users. The policy asks for `__user:KEY` and strips
/// exactly that prefix from the users it gets back.
pub(crate) const USER_TYPE: &str = "__user";

/// How many records one read asks for. The deadline is checked between
/// reads.
const READ_BATCH: usize = 512;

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

/// A graph that hands out snapshots of itself.
#[async_trait]
pub(crate) trait GraphSource: Send + Sync {
    /// The graph as it is now, for the reads of one answer.
    async fn snapshot(&self) -> Result<Box<dyn GraphReads>, String>;
    /// Changes when another database takes over from the one a snapshot
    /// was taken of.
    async fn generation(&self) -> Option<String>;
}

/// The reads one answer is built from, all of the same state. Each takes
/// many ids at a time.
#[async_trait]
pub(crate) trait GraphReads: Send + Sync {
    /// Whether each fact is live. A fact without a row, not even a deleted
    /// one, is left out.
    async fn liveness(
        &self,
        kind: FactKind,
        ids: &[Vec<String>],
    ) -> Result<Vec<(Vec<String>, bool)>, String>;
    /// The live edges with one of the ids on the given end; with
    /// `far_type`, only those to an instance of that type.
    async fn edges(
        &self,
        kind: RelationKind,
        end: EdgeEnd,
        ids: &[Vec<String>],
        far_type: Option<&str>,
    ) -> Result<Vec<RelationTriple>, String>;
}

#[async_trait]
impl GraphSource for EdgeStore {
    async fn snapshot(&self) -> Result<Box<dyn GraphReads>, String> {
        let snapshot = self.graph_snapshot().await.map_err(|e| e.to_string())?;
        Ok(Box::new(snapshot))
    }

    async fn generation(&self) -> Option<String> {
        EdgeStore::generation(self).await
    }
}

#[async_trait]
impl GraphReads for GraphSnapshot {
    async fn liveness(
        &self,
        kind: FactKind,
        ids: &[Vec<String>],
    ) -> Result<Vec<(Vec<String>, bool)>, String> {
        GraphSnapshot::liveness(self, kind, ids).map_err(|e| e.to_string())
    }

    async fn edges(
        &self,
        kind: RelationKind,
        end: EdgeEnd,
        ids: &[Vec<String>],
        far_type: Option<&str>,
    ) -> Result<Vec<RelationTriple>, String> {
        GraphSnapshot::edges(self, kind, end, ids, far_type).map_err(|e| e.to_string())
    }
}

/// One live instance as the triples name it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Node {
    tenant: Option<String>,
    /// The `related` edges a walk follows from here.
    edges: Vec<RelationTriple>,
}

/// The direction of a walk along the `related` edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Walk {
    /// From an instance to the ones a role on it may lead to.
    Down,
    /// From an instance to the ones a role on it may come from.
    Up,
}

impl Walk {
    /// The end an edge has at the instance it is followed from.
    fn near(self) -> EdgeEnd {
        match self {
            Self::Down => EdgeEnd::Source,
            Self::Up => EdgeEnd::Target,
        }
    }

    fn far(self) -> EdgeEnd {
        match self {
            Self::Down => EdgeEnd::Target,
            Self::Up => EdgeEnd::Source,
        }
    }
}

fn at(edge: &RelationTriple, end: EdgeEnd) -> &Vec<String> {
    match end {
        EdgeEnd::Source => &edge.source,
        EdgeEnd::Target => &edge.target,
    }
}

/// One answer under construction: the reads made so far, cached per
/// record, and the size of the triples collected.
struct Collector<'a> {
    reads: &'a dyn GraphReads,
    query: &'a TriplesQuery,
    limits: Limits,
    /// The liveness of the instances looked up so far.
    live: HashMap<Vec<String>, bool>,
    nodes: HashMap<Vec<String>, Option<Node>>,
    /// Keyed by their text, which keeps the answer sorted and free of
    /// repetitions.
    assignments: BTreeMap<String, Assignment>,
    relationships: BTreeMap<String, Relationship>,
    bytes: usize,
}

struct Assignment {
    role: String,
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
/// instances below it.
pub(crate) async fn actor_triples(
    reads: &dyn GraphReads,
    actor: &str,
    query: &TriplesQuery,
    limits: Limits,
) -> Result<Value, ReadError> {
    let mut answer = Collector::new(reads, query, limits);
    let id = [vec![actor.to_string()]];
    if answer.live_actors(&id).await?.is_empty() {
        return Ok(answer.finish());
    }
    let assigned = answer
        .edges(RelationKind::Assigned, EdgeEnd::Source, &id, None)
        .await?;
    let start: BTreeSet<Vec<String>> = assigned.iter().map(|edge| edge.target.clone()).collect();
    answer.walk(start, Walk::Down).await?;
    for edge in &assigned {
        answer.add_assignment(actor, edge)?;
    }
    answer.keep_what_the_caller_asked_for();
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
    let start = BTreeSet::from([instance.to_vec()]);
    let above: Vec<_> = answer.walk(start, Walk::Up).await?.into_iter().collect();
    let assigned = answer
        .edges(RelationKind::Assigned, EdgeEnd::Target, &above, None)
        .await?;
    let actors: BTreeSet<Vec<String>> = assigned.iter().map(|edge| edge.source.clone()).collect();
    let actors: Vec<_> = actors.into_iter().collect();
    let live = answer.live_actors(&actors).await?;
    for edge in &assigned {
        if let [actor] = edge.source.as_slice() {
            if live.contains(&edge.source) {
                answer.add_assignment(actor, edge)?;
            }
        }
    }
    answer.keep_what_the_caller_asked_for();
    Ok(answer.finish())
}

impl<'a> Collector<'a> {
    fn new(reads: &'a dyn GraphReads, query: &'a TriplesQuery, limits: Limits) -> Self {
        Self {
            reads,
            query,
            limits,
            live: HashMap::new(),
            nodes: HashMap::new(),
            assignments: BTreeMap::new(),
            relationships: BTreeMap::new(),
            bytes: 0,
        }
    }

    /// The edges of the ids, read in batches.
    async fn edges(
        &self,
        kind: RelationKind,
        end: EdgeEnd,
        ids: &[Vec<String>],
        far_type: Option<&str>,
    ) -> Result<Vec<RelationTriple>, ReadError> {
        let mut edges = Vec::new();
        for ids in ids.chunks(READ_BATCH) {
            self.limits.check()?;
            let read = self.reads.edges(kind, end, ids, far_type).await;
            edges.extend(read.map_err(ReadError::Store)?);
        }
        Ok(edges)
    }

    async fn liveness(
        &self,
        kind: FactKind,
        ids: &[Vec<String>],
    ) -> Result<HashMap<Vec<String>, bool>, ReadError> {
        let mut live = HashMap::new();
        for ids in ids.chunks(READ_BATCH) {
            self.limits.check()?;
            let read = self.reads.liveness(kind, ids).await;
            live.extend(read.map_err(ReadError::Store)?);
        }
        Ok(live)
    }

    /// The actors among the ids that are live.
    async fn live_actors(&self, ids: &[Vec<String>]) -> Result<BTreeSet<Vec<String>>, ReadError> {
        let live = self.liveness(FactKind::Actor, ids).await?;
        Ok(live
            .into_iter()
            .filter_map(|(id, live)| live.then_some(id))
            .collect())
    }

    /// Finds out which of the instances are live.
    async fn look_up(&mut self, ids: BTreeSet<Vec<String>>) -> Result<(), ReadError> {
        let missing: Vec<Vec<String>> = ids
            .into_iter()
            .filter(|id| !self.live.contains_key(id))
            .collect();
        let found = self.liveness(FactKind::Instance, &missing).await?;
        self.live.extend(missing.into_iter().map(|id| (id, false)));
        self.live.extend(found);
        Ok(())
    }

    /// Whether a looked-up instance is live. One that nobody looked up, or
    /// that has no row, is not.
    fn is_live(&self, id: &[String]) -> bool {
        self.live.get(id) == Some(&true)
    }

    /// Follows the relationship edges from the start instances, one level
    /// at a time, and adds each edge it follows. Returns the instances it
    /// reached, the live start instances included.
    async fn walk(
        &mut self,
        start: BTreeSet<Vec<String>>,
        walk: Walk,
    ) -> Result<BTreeSet<Vec<String>>, ReadError> {
        self.read_nodes(&start, walk).await?;
        let mut level: Vec<Vec<String>> = start
            .into_iter()
            .filter(|id| self.node(id).is_some())
            .collect();
        let mut reached: BTreeSet<Vec<String>> = level.iter().cloned().collect();
        while !level.is_empty() {
            let mut edges = Vec::new();
            for id in &level {
                for edge in self.node(id).map_or(&[][..], |node| &node.edges) {
                    edges.push((edge.clone(), at(edge, walk.far()).clone()));
                }
            }
            let next: BTreeSet<Vec<String>> = edges
                .iter()
                .map(|(_, far)| far)
                .filter(|far| !self.nodes.contains_key(*far))
                .cloned()
                .collect();
            self.read_nodes(&next, walk).await?;
            level.clear();
            for (edge, far) in edges {
                if self.add_relationship(&edge)? && reached.insert(far.clone()) {
                    level.push(far);
                }
            }
        }
        Ok(reached)
    }

    fn node(&self, id: &[String]) -> Option<&Node> {
        self.nodes.get(id)?.as_ref()
    }

    /// Reads the instances behind the ids. An instance gives no node when
    /// it is unknown, deleted, in a deleted tenant, in two tenants, or
    /// outside the asked tenants.
    async fn read_nodes(
        &mut self,
        ids: &BTreeSet<Vec<String>>,
        walk: Walk,
    ) -> Result<(), ReadError> {
        let mut read = Vec::new();
        for id in ids {
            if id.len() != 2 || self.live.get(id) == Some(&false) {
                self.nodes.insert(id.clone(), None);
            } else {
                read.push(id.clone());
            }
        }
        let related = RelationKind::Related;
        let followed = self.edges(related, walk.near(), &read, None).await?;
        // The tenants of an instance are on record on either end of its
        // edges. Of the end the walk comes from only those are of interest:
        // an instance may have any number of other edges there.
        let in_tenants: Vec<Vec<String>> =
            read.iter().filter(|id| !is_tenant(id)).cloned().collect();
        let behind = self
            .edges(related, walk.far(), &in_tenants, Some(TENANT_TYPE))
            .await?;
        let mut tenants: HashMap<Vec<String>, BTreeSet<Vec<String>>> = HashMap::new();
        for (edge, near) in followed
            .iter()
            .map(|edge| (edge, walk.near()))
            .chain(behind.iter().map(|edge| (edge, walk.far())))
        {
            tenants
                .entry(at(edge, near).clone())
                .or_default()
                .extend(tenants_of(at(edge, near), edge));
        }
        let mut edges: HashMap<Vec<String>, Vec<RelationTriple>> = HashMap::new();
        for edge in followed {
            edges
                .entry(at(&edge, walk.near()).clone())
                .or_default()
                .push(edge);
        }
        // The next level is looked up here too, in the same read.
        let look_up = read
            .iter()
            .chain(tenants.values().flatten())
            .chain(edges.values().flatten().map(|edge| at(edge, walk.far())))
            .cloned()
            .collect();
        self.look_up(look_up).await?;
        for id in read {
            let edges = edges.remove(&id).unwrap_or_default();
            let mut tenants = tenants.remove(&id).unwrap_or_default();
            if is_tenant(&id) {
                tenants = BTreeSet::from([id.clone()]);
            }
            let live = self.is_live(&id) && tenants.iter().all(|tenant| self.is_live(tenant));
            let tenant = tenants.first().and_then(|tenant| tenant.get(1)).cloned();
            let asked = self.query.tenants.is_empty()
                || tenant
                    .as_ref()
                    .is_some_and(|tenant| self.query.tenants.contains(tenant));
            // An instance belongs to one tenant; with two on record
            // neither can be vouched for.
            let node = (live && asked && tenants.len() <= 1).then_some(Node { tenant, edges });
            self.nodes.insert(id, node);
        }
        Ok(())
    }

    /// Adds one role assignment, unless its object gives no triple.
    fn add_assignment(&mut self, actor: &str, edge: &RelationTriple) -> Result<(), ReadError> {
        let Some(node) = self.node(&edge.target) else {
            return Ok(());
        };
        let triple = json!({
            "subject": end(USER_TYPE, actor, node.tenant.as_ref()),
            "predicate": {"id": edge.key, "type": "role"},
            "object": end(&edge.target[0], &edge.target[1], node.tenant.as_ref()),
        });
        let text = self.count(&triple)?;
        let assignment = Assignment {
            role: edge.key.clone(),
            object: edge.target.clone(),
            triple,
        };
        self.assignments.insert(text, assignment);
        Ok(())
    }

    /// Adds one relationship edge; false when an end gives no triple or
    /// the edge leaves the tenant.
    fn add_relationship(&mut self, edge: &RelationTriple) -> Result<bool, ReadError> {
        let (Some(source), Some(target)) = (self.node(&edge.source), self.node(&edge.target))
        else {
            return Ok(false);
        };
        if source.tenant != target.tenant {
            return Ok(false);
        }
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

    /// Applies the filters that need the whole answer.
    fn keep_what_the_caller_asked_for(&mut self) {
        self.keep_what_leads_to_the_asked_instances();
        // The caller names the tenant roles it wants. Another role in the
        // tenant stays only when an asked one may be derived from it.
        let roles = &self.query.roles;
        if !roles.is_empty() {
            let leads_on: BTreeSet<&Vec<String>> =
                self.relationships.values().map(|r| &r.subject).collect();
            self.assignments.retain(|_, assignment| {
                !is_tenant(&assignment.object)
                    || roles.contains(&assignment.role)
                    || leads_on.contains(&assignment.object)
            });
        }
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

/// The tenants one edge places an instance in, which has the edge on
/// either end.
fn tenants_of(id: &[String], edge: &RelationTriple) -> Option<Vec<String>> {
    if is_tenant(id) {
        return None;
    }
    [&edge.source, &edge.target]
        .into_iter()
        .find(|end| is_tenant(end))
        .cloned()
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
