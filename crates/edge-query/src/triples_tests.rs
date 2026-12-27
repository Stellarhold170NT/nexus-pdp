use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// A graph in memory, with a switch that makes every read fail.
#[derive(Default)]
struct Graph {
    facts: HashMap<(bool, Vec<String>), bool>,
    assigned: Vec<RelationTriple>,
    related: Vec<RelationTriple>,
    broken: AtomicBool,
    delay: Duration,
    reads: AtomicUsize,
}

fn id(text: &str) -> Vec<String> {
    text.splitn(2, ':').map(str::to_string).collect()
}

impl Graph {
    fn with(mut self, actors: &[&str], instances: &[&str]) -> Self {
        for actor in actors {
            self.facts.insert((true, vec![(*actor).to_string()]), true);
        }
        for instance in instances {
            self.facts.insert((false, id(instance)), true);
        }
        self
    }

    fn delete(mut self, instance: &str) -> Self {
        self.facts.insert((false, id(instance)), false);
        self
    }

    fn assign(mut self, actor: &str, role: &str, instance: &str) -> Self {
        self.assigned.push(RelationTriple {
            key: role.into(),
            source: vec![actor.into()],
            target: id(instance),
        });
        self
    }

    fn relate(mut self, subject: &str, relation: &str, object: &str) -> Self {
        self.related.push(RelationTriple {
            key: relation.into(),
            source: id(subject),
            target: id(object),
        });
        self
    }

    fn read<T>(&self, answer: T) -> Result<T, String> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(self.delay);
        if self.broken.load(Ordering::Relaxed) {
            return Err("the disk is gone".into());
        }
        Ok(answer)
    }
}

#[async_trait]
impl GraphReads for Graph {
    async fn alive(&self, kind: FactKind, id: &[String]) -> Result<Option<bool>, String> {
        self.read(
            self.facts
                .get(&(kind == FactKind::Actor, id.to_vec()))
                .copied(),
        )
    }
    async fn assigned_from(&self, actor: &str) -> Result<Vec<RelationTriple>, String> {
        self.read(
            self.assigned
                .iter()
                .filter(|e| e.source[0] == actor)
                .cloned()
                .collect(),
        )
    }
    async fn assigned_to(&self, instance: &[String]) -> Result<Vec<RelationTriple>, String> {
        self.read(
            self.assigned
                .iter()
                .filter(|e| e.target == instance)
                .cloned()
                .collect(),
        )
    }
    async fn related_touching(&self, instance: &[String]) -> Result<Vec<RelationTriple>, String> {
        self.read(
            self.related
                .iter()
                .filter(|e| e.source == instance || e.target == instance)
                .cloned()
                .collect(),
        )
    }
}

fn limits() -> Limits {
    Limits {
        deadline: Instant::now() + Duration::from_secs(60),
        max_response_bytes: 1 << 20,
    }
}

/// `u1` edits the tenant `t1` and the folder `f1` above `doc:1`, both in
/// `t1`, and views `doc:2` in `t2`.
fn graph() -> Graph {
    Graph::default()
        .with(
            &["u1", "u2"],
            &[
                "__tenant:t1",
                "__tenant:t2",
                "folder:f1",
                "doc:1",
                "doc:2",
                "doc:3",
            ],
        )
        .assign("u1", "editor", "__tenant:t1")
        .assign("u1", "editor", "folder:f1")
        .assign("u1", "viewer", "doc:2")
        .assign("u2", "viewer", "doc:1")
        .relate("folder:f1", "parent", "doc:1")
        .relate("doc:3", "parent", "folder:f1")
        .relate("__tenant:t1", "holds", "folder:f1")
        .relate("doc:1", "in", "__tenant:t1")
        .relate("__tenant:t2", "holds", "doc:2")
}

/// The triples as `subject -predicate-> object@tenant` lines.
fn lines(answer: &Value, list: &str) -> Vec<String> {
    let end = |v: &Value| {
        format!(
            "{}:{}",
            v["type"].as_str().unwrap(),
            v["id"].as_str().unwrap()
        )
    };
    let mut lines: Vec<String> = answer[list]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            let kind = if list == "assignments" {
                "role"
            } else {
                "relation"
            };
            assert_eq!(t["predicate"]["type"], kind);
            format!(
                "{} -{}-> {}@{}",
                end(&t["subject"]),
                t["predicate"]["id"].as_str().unwrap(),
                end(&t["object"]),
                t["object"]["tenant"].as_str().unwrap_or("?")
            )
        })
        .collect();
    lines.sort();
    lines
}

fn query(tenants: &[&str], resources: &[&str], instances: &[&str]) -> TriplesQuery {
    let own = |list: &[&str]| list.iter().map(|s| (*s).to_string()).collect();
    TriplesQuery {
        tenants: own(tenants),
        resources: own(resources),
        resource_instances: own(instances),
        ..TriplesQuery::default()
    }
}

async fn actor(graph: &Graph, query: &TriplesQuery) -> (Vec<String>, Vec<String>) {
    let answer = actor_triples(graph, "u1", query, limits()).await.unwrap();
    (
        lines(&answer, "assignments"),
        lines(&answer, "relationships"),
    )
}

#[tokio::test]
async fn an_assignment_has_the_shape_the_plug_in_reads() {
    let graph =
        Graph::default()
            .with(&["u1"], &["__tenant:t1"])
            .assign("u1", "editor", "__tenant:t1");
    let answer = actor_triples(&graph, "u1", &TriplesQuery::default(), limits())
        .await
        .unwrap();
    assert_eq!(
        answer,
        json!({
            "assignments": [{
                "subject": {"id": "u1", "type": "__user", "tenant": "t1"},
                "predicate": {"id": "editor", "type": "role"},
                "object": {"id": "t1", "type": "__tenant", "tenant": "t1"},
            }],
            "relationships": [],
        })
    );
}

#[tokio::test]
async fn an_actor_gets_its_roles_and_the_edges_below_them() {
    let (assignments, relationships) = actor(&graph(), &TriplesQuery::default()).await;
    assert_eq!(
        assignments,
        [
            "__user:u1 -editor-> __tenant:t1@t1",
            "__user:u1 -editor-> folder:f1@t1",
            "__user:u1 -viewer-> doc:2@t2",
        ]
    );
    // The edge above the folder leads to no role of the actor.
    assert_eq!(relationships, ["folder:f1 -parent-> doc:1@t1"]);
}

#[tokio::test]
async fn the_filters_narrow_the_answer_without_losing_a_derived_role() {
    let (assignments, _) = actor(&graph(), &query(&["t2"], &[], &[])).await;
    assert_eq!(assignments, ["__user:u1 -viewer-> doc:2@t2"]);
    let (assignments, _) = actor(&graph(), &query(&["t9"], &[], &[])).await;
    assert_eq!(assignments, [""; 0]);
    // The role on doc:1 comes from the folder, which has to stay.
    let (assignments, relationships) = actor(&graph(), &query(&["t1"], &["doc"], &["doc:1"])).await;
    assert_eq!(assignments, ["__user:u1 -editor-> folder:f1@t1"]);
    assert_eq!(relationships, ["folder:f1 -parent-> doc:1@t1"]);
    let (assignments, _) = actor(&graph(), &query(&[], &["folder"], &["doc:1"])).await;
    assert_eq!(assignments, [""; 0]);
}

#[tokio::test]
async fn an_instance_gets_its_users_and_those_above_it() {
    let answer = instance_triples(&graph(), &id("doc:1"), &TriplesQuery::default(), limits())
        .await
        .unwrap();
    assert_eq!(
        lines(&answer, "assignments"),
        [
            "__user:u1 -editor-> folder:f1@t1",
            "__user:u2 -viewer-> doc:1@t1"
        ]
    );
    assert_eq!(
        lines(&answer, "relationships"),
        [
            "doc:3 -parent-> folder:f1@t1",
            "folder:f1 -parent-> doc:1@t1"
        ]
    );
}

#[tokio::test]
async fn the_role_filter_applies_to_the_users_of_a_tenant() {
    let graph = graph().assign("u2", "viewer", "__tenant:t1");
    let only = |role: &str| TriplesQuery {
        roles: vec![role.into()],
        ..TriplesQuery::default()
    };
    let answer = instance_triples(&graph, &id("__tenant:t1"), &only("viewer"), limits())
        .await
        .unwrap();
    assert_eq!(
        lines(&answer, "assignments"),
        ["__user:u2 -viewer-> __tenant:t1@t1"]
    );
    // On another instance the asked role may be a derived one.
    let answer = instance_triples(&graph, &id("doc:1"), &only("viewer"), limits())
        .await
        .unwrap();
    assert_eq!(lines(&answer, "assignments").len(), 2);
}

#[tokio::test]
async fn an_unknown_id_is_an_empty_answer() {
    let empty = json!({"assignments": [], "relationships": []});
    let query = TriplesQuery::default();
    assert_eq!(
        actor_triples(&graph(), "nobody", &query, limits()).await,
        Ok(empty.clone())
    );
    assert_eq!(
        instance_triples(&graph(), &id("doc:none"), &query, limits()).await,
        Ok(empty)
    );
}

#[tokio::test]
async fn deleted_or_contradicting_facts_give_no_role() {
    for instance in ["folder:f1", "__tenant:t1"] {
        let (assignments, _) = actor(&graph().delete(instance), &TriplesQuery::default()).await;
        assert!(
            !assignments.contains(&"__user:u1 -editor-> folder:f1@t1".to_string()),
            "{instance}"
        );
    }
    let two = graph().relate("__tenant:t1", "holds", "doc:2");
    let (assignments, _) = actor(&two, &TriplesQuery::default()).await;
    assert!(!assignments.iter().any(|line| line.contains("doc:2")));
}

#[tokio::test]
async fn an_instance_without_a_tenant_never_passes_a_tenant_filter() {
    let graph = Graph::default()
        .with(&["u1"], &["doc:9"])
        .assign("u1", "viewer", "doc:9");
    assert_eq!(
        actor(&graph, &TriplesQuery::default()).await.0,
        ["__user:u1 -viewer-> doc:9@?"]
    );
    assert_eq!(actor(&graph, &query(&["t1"], &[], &[])).await.0, [""; 0]);
}

#[tokio::test]
async fn a_cycle_ends() {
    let graph = graph().relate("doc:1", "parent", "folder:f1");
    assert_eq!(actor(&graph, &TriplesQuery::default()).await.1.len(), 2);
}

#[tokio::test]
async fn a_failed_read_is_an_error() {
    let graph = graph();
    graph.broken.store(true, Ordering::Relaxed);
    let query = TriplesQuery::default();
    let failed = Err(ReadError::Store("the disk is gone".into()));
    assert_eq!(actor_triples(&graph, "u1", &query, limits()).await, failed);
    assert_eq!(
        instance_triples(&graph, &id("doc:1"), &query, limits()).await,
        failed
    );
}

#[tokio::test]
async fn the_work_stops_at_the_deadline_and_at_the_size_limit() {
    let slow = Graph {
        delay: Duration::from_millis(30),
        ..graph()
    };
    let short = Limits {
        deadline: Instant::now() + Duration::from_millis(50),
        ..limits()
    };
    let query = TriplesQuery::default();
    assert_eq!(
        actor_triples(&slow, "u1", &query, short).await,
        Err(ReadError::Deadline)
    );
    assert!(slow.reads.load(Ordering::Relaxed) <= 3);
    let small = Limits {
        max_response_bytes: 100,
        ..limits()
    };
    assert_eq!(
        actor_triples(&graph(), "u1", &query, small).await,
        Err(ReadError::TooLarge)
    );
}
