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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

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

/// How many liveness lookups of one table a request makes one by one
/// before it reads the live records of the table at once. One lookup costs
/// about half of what a read over a whole table costs.
const SINGLE_LOOKUPS: usize = 4;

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
    /// The ids of every stored fact of one table that is not deleted.
    async fn live(&self, kind: FactKind) -> Result<HashSet<Vec<String>>, String>;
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

    async fn live(&self, kind: FactKind) -> Result<HashSet<Vec<String>>, String> {
        let rows = self.live_facts(kind).await.map_err(|e| e.to_string())?;
        Ok(rows.into_iter().map(|row| row.id).collect())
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
    /// The `related` edges that touch the node.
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
    /// The end an edge leads to when it is walked from `id`; `None` when
    /// it runs the other way.
    fn from<'e>(self, edge: &'e RelationTriple, id: &[String]) -> Option<&'e Vec<String>> {
        let (near, far) = match self {
            Self::Down => (&edge.source, &edge.target),
            Self::Up => (&edge.target, &edge.source),
        };
        (near == id).then_some(far)
    }
}

/// What is known about the liveness of the records of one table.
#[derive(Default)]
struct Liveness {
    known: HashMap<Vec<String>, bool>,
    /// The table was read as a whole: an id that is not known is not live.
    complete: bool,
}

/// One answer under construction: the reads made so far, cached per
/// record, and the size of the triples collected.
struct Collector<'a> {
    reads: &'a dyn GraphReads,
    query: &'a TriplesQuery,
    limits: Limits,
    actors: Liveness,
    instances: Liveness,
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
    let id = vec![actor.to_string()];
    answer.look_up(FactKind::Actor, vec![id.clone()]).await?;
    if !answer.is_live(FactKind::Actor, &id) {
        return Ok(answer.finish());
    }
    limits.check()?;
    let assigned = reads.assigned_from(actor).await.map_err(ReadError::Store)?;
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
    let above = answer.walk(start, Walk::Up).await?;
    let mut assigned = Vec::new();
    for id in &above {
        limits.check()?;
        assigned.extend(reads.assigned_to(id).await.map_err(ReadError::Store)?);
    }
    let actors = assigned.iter().map(|edge| edge.source.clone()).collect();
    answer.look_up(FactKind::Actor, actors).await?;
    for edge in &assigned {
        if let [actor] = edge.source.as_slice() {
            if answer.is_live(FactKind::Actor, &edge.source) {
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
            actors: Liveness::default(),
            instances: Liveness::default(),
            nodes: HashMap::new(),
            assignments: BTreeMap::new(),
            relationships: BTreeMap::new(),
            bytes: 0,
        }
    }

    fn liveness(&mut self, kind: FactKind) -> &mut Liveness {
        match kind {
            FactKind::Actor => &mut self.actors,
            FactKind::Instance => &mut self.instances,
        }
    }

    /// Finds out which of the records are live.
    async fn look_up(&mut self, kind: FactKind, ids: Vec<Vec<String>>) -> Result<(), ReadError> {
        let (reads, limits) = (self.reads, self.limits);
        let liveness = self.liveness(kind);
        if liveness.complete {
            return Ok(());
        }
        let missing: BTreeSet<Vec<String>> = ids
            .into_iter()
            .filter(|id| !liveness.known.contains_key(id))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        if liveness.known.len() + missing.len() > SINGLE_LOOKUPS {
            limits.check()?;
            let live = reads.live(kind).await.map_err(ReadError::Store)?;
            liveness.known = live.into_iter().map(|id| (id, true)).collect();
            liveness.complete = true;
            return Ok(());
        }
        for id in missing {
            limits.check()?;
            let alive = reads.alive(kind, &id).await.map_err(ReadError::Store)?;
            liveness.known.insert(id, alive == Some(true));
        }
        Ok(())
    }

    /// Whether a looked-up record is live. A record nobody looked up is
    /// not.
    fn is_live(&mut self, kind: FactKind, id: &[String]) -> bool {
        self.liveness(kind).known.get(id) == Some(&true)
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
                    if let Some(far) = walk.from(edge, id) {
                        edges.push((edge.clone(), far.clone()));
                    }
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
        let mut look_up: Vec<Vec<String>> = ids.iter().cloned().collect();
        for id in ids {
            let known = self.instances.known.get(id);
            if id.len() != 2
                || known == Some(&false)
                || (known.is_none() && self.instances.complete)
            {
                self.nodes.insert(id.clone(), None);
                continue;
            }
            self.limits.check()?;
            let edges = self
                .reads
                .related_touching(id)
                .await
                .map_err(ReadError::Store)?;
            look_up.extend(tenants_of(id, &edges));
            // The next level is asked for here too: with all ids of the
            // two levels at hand one read over the table is enough.
            look_up.extend(edges.iter().filter_map(|edge| walk.from(edge, id)).cloned());
            read.push((id, edges));
        }
        self.look_up(FactKind::Instance, look_up).await?;
        for (id, edges) in read {
            let tenants = tenants_of(id, &edges);
            let mut live = self.is_live(FactKind::Instance, id);
            for tenant in &tenants {
                live &= self.is_live(FactKind::Instance, tenant);
            }
            let tenant = tenants.first().and_then(|tenant| tenant.get(1)).cloned();
            let asked = self.query.tenants.is_empty()
                || tenant
                    .as_ref()
                    .is_some_and(|tenant| self.query.tenants.contains(tenant));
            // An instance belongs to one tenant; with two on record
            // neither can be vouched for.
            let node = (live && asked && tenants.len() <= 1).then_some(Node { tenant, edges });
            self.nodes.insert(id.clone(), node);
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

/// The tenants an instance is in: a tenant is in itself, any other
/// instance in every tenant it shares an edge with.
fn tenants_of(id: &[String], edges: &[RelationTriple]) -> BTreeSet<Vec<String>> {
    if is_tenant(id) {
        return BTreeSet::from([id.to_vec()]);
    }
    edges
        .iter()
        .flat_map(|edge| [&edge.source, &edge.target])
        .filter(|end| is_tenant(end))
        .cloned()
        .collect()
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
