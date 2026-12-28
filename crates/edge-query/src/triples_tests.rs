use super::*;
use crate::store::StoreSource;
use edge_store::relations::{RelationEndpoint, RelationSettlement};
use edge_store::FactSettlement;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// A graph in memory, with a switch that makes every read fail.
#[derive(Default)]
struct Graph {
    facts: HashMap<(bool, Vec<String>), bool>,
    assigned: Vec<RelationTriple>,
    related: Vec<RelationTriple>,
    broken: AtomicBool,
    /// The one read that fails, counted from 1.
    broken_read: Option<usize>,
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
        let read = self.reads.fetch_add(1, Ordering::Relaxed) + 1;
        std::thread::sleep(self.delay);
        if self.broken.load(Ordering::Relaxed) || self.broken_read == Some(read) {
            return Err("the disk is gone".into());
        }
        Ok(answer)
    }
}

#[async_trait]
impl GraphReads for Graph {
    async fn liveness(
        &self,
        kind: FactKind,
        ids: &[Vec<String>],
    ) -> Result<Vec<(Vec<String>, bool)>, String> {
        let live = |id: &Vec<String>| self.facts.get(&(kind == FactKind::Actor, id.clone()));
        self.read(
            ids.iter()
                .filter_map(|id| Some((id.clone(), *live(id)?)))
                .collect(),
        )
    }
    async fn edges(
        &self,
        kind: RelationKind,
        end: EdgeEnd,
        ids: &[Vec<String>],
        far_type: Option<&str>,
    ) -> Result<Vec<RelationTriple>, String> {
        let (edges, far) = match (kind, end) {
            (RelationKind::Assigned, EdgeEnd::Source) => (&self.assigned, EdgeEnd::Target),
            (RelationKind::Assigned, EdgeEnd::Target) => (&self.assigned, EdgeEnd::Source),
            (RelationKind::Related, EdgeEnd::Source) => (&self.related, EdgeEnd::Target),
            (RelationKind::Related, EdgeEnd::Target) => (&self.related, EdgeEnd::Source),
        };
        self.read(
            edges
                .iter()
                .filter(|e| ids.contains(at(e, end)))
                .filter(|e| far_type.is_none_or(|kind| at(e, far)[0] == kind))
                .cloned()
                .collect(),
        )
    }
}

/// A source that hands out the one graph, and what it is asked.
struct Fixed {
    graph: std::sync::Arc<Graph>,
    /// The generations it names, one per question; the last one stays.
    generations: std::sync::Mutex<Vec<&'static str>>,
}

#[async_trait]
impl GraphReads for std::sync::Arc<Graph> {
    async fn liveness(
        &self,
        kind: FactKind,
        ids: &[Vec<String>],
    ) -> Result<Vec<(Vec<String>, bool)>, String> {
        self.as_ref().liveness(kind, ids).await
    }
    async fn edges(
        &self,
        kind: RelationKind,
        end: EdgeEnd,
        ids: &[Vec<String>],
        far_type: Option<&str>,
    ) -> Result<Vec<RelationTriple>, String> {
        self.as_ref().edges(kind, end, ids, far_type).await
    }
}

#[async_trait]
impl GraphSource for Fixed {
    async fn snapshot(&self) -> Result<Box<dyn GraphReads>, String> {
        self.graph
            .read(Box::new(std::sync::Arc::clone(&self.graph)) as Box<dyn GraphReads>)
    }
    async fn generation(&self) -> Option<String> {
        let mut generations = self.generations.lock().unwrap();
        let next = generations.first().map(ToString::to_string);
        if generations.len() > 1 {
            generations.remove(0);
        }
        next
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
    assert_eq!(
        relationships,
        [
            "__tenant:t1 -holds-> folder:f1@t1",
            "doc:1 -in-> __tenant:t1@t1",
            "folder:f1 -parent-> doc:1@t1",
        ]
    );
}

#[tokio::test]
async fn the_filters_narrow_the_answer_without_losing_a_derived_role() {
    let (assignments, _) = actor(&graph(), &query(&["t2"], &[], &[])).await;
    assert_eq!(assignments, ["__user:u1 -viewer-> doc:2@t2"]);
    let (assignments, _) = actor(&graph(), &query(&["t9"], &[], &[])).await;
    assert_eq!(assignments, [""; 0]);
    // The role on doc:1 comes from the folder, which has to stay.
    let (assignments, relationships) = actor(&graph(), &query(&["t1"], &["doc"], &["doc:1"])).await;
    // So has the role in the tenant that holds the folder.
    assert_eq!(
        assignments,
        [
            "__user:u1 -editor-> __tenant:t1@t1",
            "__user:u1 -editor-> folder:f1@t1"
        ]
    );
    assert_eq!(
        relationships,
        [
            "__tenant:t1 -holds-> folder:f1@t1",
            "doc:1 -in-> __tenant:t1@t1",
            "folder:f1 -parent-> doc:1@t1",
        ]
    );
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
            "__user:u1 -editor-> __tenant:t1@t1",
            "__user:u1 -editor-> folder:f1@t1",
            "__user:u2 -viewer-> doc:1@t1"
        ]
    );
    // `doc:3` is in no tenant on record, so it leads into none.
    assert_eq!(
        lines(&answer, "relationships"),
        [
            "__tenant:t1 -holds-> folder:f1@t1",
            "doc:1 -in-> __tenant:t1@t1",
            "folder:f1 -parent-> doc:1@t1"
        ]
    );
}

#[tokio::test]
async fn the_role_filter_applies_to_the_users_of_a_tenant() {
    let graph = Graph::default()
        .with(&["u1", "u2"], &["__tenant:t1", "doc:1", "folder:f1"])
        .assign("u1", "editor", "__tenant:t1")
        .assign("u2", "viewer", "__tenant:t1")
        .assign("u1", "editor", "doc:1")
        .relate("__tenant:t1", "holds", "doc:1");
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
    assert_eq!(lines(&answer, "assignments").len(), 3);
    // The asked role may come back to the tenant from an instance in it.
    let graph =
        graph
            .relate("__tenant:t1", "holds", "folder:f1")
            .relate("folder:f1", "in", "__tenant:t1");
    let answer = instance_triples(&graph, &id("__tenant:t1"), &only("viewer"), limits())
        .await
        .unwrap();
    assert_eq!(lines(&answer, "assignments").len(), 2);
}

#[tokio::test]
async fn a_role_in_the_tenant_leads_to_the_instances_in_it() {
    let graph = Graph::default()
        .with(
            &["u1"],
            &["__tenant:t1", "__tenant:t2", "folder:f1", "doc:1", "doc:2"],
        )
        .assign("u1", "admin", "__tenant:t1")
        .relate("__tenant:t1", "parent", "folder:f1")
        .relate("folder:f1", "parent", "doc:1")
        .relate("__tenant:t1", "parent", "doc:1")
        .relate("__tenant:t2", "parent", "doc:2");
    let edges = [
        "__tenant:t1 -parent-> doc:1@t1",
        "__tenant:t1 -parent-> folder:f1@t1",
        "folder:f1 -parent-> doc:1@t1",
    ];
    let (assignments, relationships) = actor(&graph, &TriplesQuery::default()).await;
    assert_eq!(assignments, ["__user:u1 -admin-> __tenant:t1@t1"]);
    assert_eq!(relationships, edges);
    let answer = instance_triples(&graph, &id("doc:1"), &TriplesQuery::default(), limits())
        .await
        .unwrap();
    assert_eq!(lines(&answer, "assignments"), assignments);
    assert_eq!(lines(&answer, "relationships"), edges);
}

#[tokio::test]
async fn no_edge_leaves_a_tenant() {
    let graph = Graph::default()
        .with(
            &["u1"],
            &[
                "__tenant:t1",
                "__tenant:t2",
                "folder:f1",
                "doc:2",
                "doc:3",
                "doc:4",
            ],
        )
        .assign("u1", "admin", "__tenant:t1")
        .assign("u1", "editor", "folder:f1")
        .relate("__tenant:t1", "parent", "folder:f1")
        .relate("__tenant:t2", "parent", "doc:2")
        // Straight across, through an instance without a tenant, and
        // between the tenants themselves.
        .relate("folder:f1", "parent", "doc:2")
        .relate("folder:f1", "parent", "doc:3")
        .relate("doc:3", "parent", "doc:2")
        .relate("__tenant:t1", "parent", "__tenant:t2");
    let (_, relationships) = actor(&graph, &TriplesQuery::default()).await;
    assert_eq!(relationships, ["__tenant:t1 -parent-> folder:f1@t1"]);
    for (instance, own) in [
        ("doc:2", &["__tenant:t2 -parent-> doc:2@t2"][..]),
        ("doc:3", &[]),
        ("__tenant:t2", &[]),
    ] {
        let answer = instance_triples(&graph, &id(instance), &TriplesQuery::default(), limits())
            .await
            .unwrap();
        assert_eq!(lines(&answer, "assignments"), [""; 0], "{instance}");
        assert_eq!(lines(&answer, "relationships"), own, "{instance}");
    }
}

/// Edges whose ends were never stored, next to one that is whole. With
/// `more` instances the liveness comes from one read over the table.
#[tokio::test]
async fn a_record_that_was_never_stored_gives_no_role() {
    for more in [0, 10] {
        let mut graph = Graph::default()
            .with(&["u1"], &["doc:1", "doc:2"])
            .assign("u1", "viewer", "doc:1")
            .assign("u1", "viewer", "doc:never")
            .assign("never", "viewer", "doc:1")
            .assign("u1", "viewer", "doc:2")
            .relate("__tenant:never", "holds", "doc:2")
            .relate("doc:1", "parent", "doc:none");
        for n in 0..more {
            let (user, doc) = (format!("more{n}"), format!("doc:more{n}"));
            graph = graph
                .with(&[&user], &[&doc])
                .assign(&user, "viewer", "doc:1")
                .relate("doc:1", "parent", &doc);
        }
        let (assignments, relationships) = actor(&graph, &TriplesQuery::default()).await;
        assert_eq!(assignments, ["__user:u1 -viewer-> doc:1@?"], "{more}");
        assert_eq!(relationships.len(), more);
        assert!(!relationships.iter().any(|line| line.contains("none")));
        let answer = instance_triples(&graph, &id("doc:1"), &TriplesQuery::default(), limits())
            .await
            .unwrap();
        let users = lines(&answer, "assignments");
        assert_eq!(users.len(), more + 1);
        assert!(
            !users.iter().any(|line| line.contains("never")),
            "{users:?}"
        );
        let absent = Graph::default().assign("never", "viewer", "doc:1");
        let nobody = actor_triples(&absent, "never", &TriplesQuery::default(), limits())
            .await
            .unwrap();
        assert_eq!(lines(&nobody, "assignments"), [""; 0]);
    }
}

/// The same with so few records that each is looked up on its own.
#[tokio::test]
async fn an_absent_or_deleted_record_of_a_small_graph_gives_no_role() {
    let whole = || {
        Graph::default()
            .with(&["u1"], &["__tenant:t1", "doc:1", "doc:2"])
            .assign("u1", "viewer", "doc:1")
            .relate("__tenant:t1", "holds", "doc:1")
            .relate("__tenant:t1", "holds", "doc:2")
            .relate("doc:1", "parent", "doc:2")
    };
    let nothing = (Vec::new(), Vec::new());
    for deleted in [None, Some(false)] {
        let without = |actor: bool, record: Vec<String>| {
            let mut graph = whole();
            graph.facts.remove(&(actor, record.clone()));
            if let Some(alive) = deleted {
                graph.facts.insert((actor, record), alive);
            }
            graph
        };
        let user = without(true, vec!["u1".to_string()]);
        assert_eq!(actor(&user, &TriplesQuery::default()).await, nothing);
        let answer = instance_triples(&user, &id("doc:2"), &TriplesQuery::default(), limits())
            .await
            .unwrap();
        assert_eq!(lines(&answer, "assignments"), [""; 0]);
        for record in ["doc:1", "__tenant:t1"] {
            let graph = without(false, id(record));
            assert_eq!(
                actor(&graph, &TriplesQuery::default()).await,
                nothing,
                "{record}"
            );
        }
        let below = without(false, id("doc:2"));
        let (roles, edges) = actor(&below, &TriplesQuery::default()).await;
        assert_eq!(roles, ["__user:u1 -viewer-> doc:1@t1"]);
        assert_eq!(edges, [""; 0]);
    }
    assert_eq!(actor(&whole(), &TriplesQuery::default()).await.1.len(), 1);
}

#[tokio::test]
async fn a_walk_makes_a_few_reads_per_level() {
    let mut graph = Graph::default()
        .with(&["u1"], &["__tenant:t1", "folder:f1"])
        .assign("u1", "editor", "folder:f1")
        .relate("__tenant:t1", "holds", "folder:f1");
    for n in 0..100 {
        let doc = format!("doc:{n}");
        graph = graph
            .with(&[], &[&doc])
            .relate("__tenant:t1", "holds", &doc)
            .relate("folder:f1", "parent", &doc);
    }
    assert_eq!(actor(&graph, &TriplesQuery::default()).await.1.len(), 100);
    // The user and its roles; the edges below, the tenants and the
    // liveness of the folder and of its content, all of it known by then.
    assert_eq!(graph.reads.load(Ordering::Relaxed), 7);
}

/// The answer of the loopback over the graph, as OPA gets it.
async fn served(graph: Graph, path: &str) -> (u16, String) {
    served_across(graph, vec!["one"], path).await
}

async fn served_across(graph: Graph, generations: Vec<&'static str>, path: &str) -> (u16, String) {
    use tower::ServiceExt as _;
    let store = std::sync::Arc::new(EdgeStore::open_in_memory().await.unwrap());
    let graph = Fixed {
        graph: std::sync::Arc::new(graph),
        generations: std::sync::Mutex::new(generations),
    };
    let source = StoreSource::over(store, std::sync::Arc::new(graph));
    let token = edge_config::Secret::from("loopback-token".to_string());
    let request = axum::http::Request::builder()
        .uri(path)
        .header("Authorization", "Bearer loopback-token")
        .body(axum::body::Body::empty())
        .unwrap();
    let router = crate::query_router_with_timeout(
        Some(token),
        std::sync::Arc::new(source),
        Duration::from_secs(60),
    );
    let response = router.oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn no_failed_read_reaches_opa_as_an_empty_answer() {
    let stored = || graph().with(&["a b"], &["doc:a b"]);
    for path in [
        "/v1/actors/__user:u1/triples?env_id=e",
        "/v1/actors/__user:a%20b/triples?env_id=e",
        "/v1/instances/doc:1/triples?env_id=e",
        "/v1/instances/doc:a%20b/triples?env_id=e",
        "/v1/instances/__tenant:t1/triples?env_id=e&roles=editor",
    ] {
        let mut read = 1;
        loop {
            let broken = Graph {
                broken_read: Some(read),
                ..stored()
            };
            let (status, body) = served(broken, path).await;
            if status == 200 {
                break;
            }
            assert_eq!(status, 500, "{path} read {read}: {body}");
            assert!(!body.contains("assignments"), "{body}");
            read += 1;
        }
        // Past the last read nothing fails any more.
        assert!(read > 3, "{path} made {read} reads");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_record_under_the_same_line_is_a_conflict() {
    let gone = |actor: bool, id: Vec<String>| {
        let mut graph = graph().with(&["a b", "u%20x"], &["doc:a b", "doc:u%20x"]);
        graph.facts.insert((actor, id), false);
        graph
    };
    let text = |parts: &[&str]| parts.iter().map(|part| (*part).to_string()).collect();
    let actor = "/v1/actors/__user:a%20b/triples?env_id=e";
    let instance = "/v1/instances/doc:a%20b/triples?env_id=e";
    // A deleted record under the other reading counts as well.
    assert_eq!(served(gone(true, text(&["a%20b"])), actor).await.0, 409);
    assert_eq!(
        served(gone(false, text(&["doc", "a%20b"])), instance)
            .await
            .0,
        409
    );
    // A live one too, and without one the request is answered.
    for path in [
        "/v1/actors/__user:u%20x/triples?env_id=e",
        "/v1/instances/doc:u%20x/triples?env_id=e",
    ] {
        assert_eq!(served(gone(true, text(&["other"])), path).await.0, 409);
    }
    for path in [actor, instance] {
        assert_eq!(served(gone(true, text(&["other"])), path).await.0, 200);
    }
    // The text alone shows two readings here.
    for path in [
        "/v1/actors/__user:a%20b%23c/triples?env_id=e",
        "/v1/instances/doc:%60%FF/triples?env_id=e",
    ] {
        assert_eq!(served(graph(), path).await.0, 409, "{path}");
    }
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
    assert_eq!(actor(&graph, &TriplesQuery::default()).await.1.len(), 4);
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

/// Reads that fail because another database took over start once more;
/// any other failure is one.
#[tokio::test(flavor = "multi_thread")]
async fn a_generation_swap_under_the_reads_is_no_failure() {
    let path = "/v1/actors/__user:u1/triples?env_id=e";
    let whole = served(graph(), path).await;
    assert_eq!(whole.0, 200);
    for read in 1..5 {
        let broken = || Graph {
            broken_read: Some(read),
            ..graph()
        };
        assert_eq!(
            served_across(broken(), vec!["one", "two"], path).await,
            whole
        );
        assert_eq!(served(broken(), path).await.0, 500);
    }
    let down = graph();
    down.broken.store(true, Ordering::Relaxed);
    let served = served_across(down, vec!["one", "two"], path).await;
    assert_eq!(served.0, 500);
}

/// A small generator, so that a failure repeats.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).unwrap() % sides
    }
}

/// A random graph in memory and the same one in a store, with deleted and
/// missing records, deleted edges, edges between tenants, instances in no
/// or two tenants, cycles and self loops.
async fn random_pair(dice: &mut Dice) -> (Graph, EdgeStore, Vec<String>) {
    let store = EdgeStore::open_in_memory().await.unwrap();
    let mut graph = Graph::default();
    let mut names: Vec<String> = (0..3).map(|n| format!("__tenant:t{n}")).collect();
    names.extend((0..12).map(|n| format!("{}:k{n}", ["doc", "folder"][n % 2])));
    let actors: Vec<String> = (0..4).map(|n| format!("u{n}")).collect();
    let actor_ids = actors.iter().map(|a| (FactKind::Actor, vec![a.clone()]));
    let instance_ids = names.iter().map(|name| (FactKind::Instance, id(name)));
    for (kind, id) in actor_ids.chain(instance_ids) {
        let live = match dice.roll(10) {
            0 => continue,
            1 => false,
            _ => true,
        };
        let fact = FactSettlement {
            kind,
            id: id.clone(),
            last_changed_ns: 1,
            last_tx_ulid: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
            attributes: None,
        };
        if live {
            store.set_fact(&fact).await.unwrap();
        } else {
            store.delete_fact(&fact).await.unwrap();
        }
        graph.facts.insert((kind == FactKind::Actor, id), live);
    }
    let mut settled = BTreeSet::new();
    for n in 0..45 {
        let assigned = n < 12;
        let source = if assigned {
            vec![actors[dice.roll(actors.len())].clone()]
        } else {
            id(&names[dice.roll(names.len())])
        };
        let edge = RelationTriple {
            key: ["r1", "r2"][dice.roll(2)].to_string(),
            source,
            target: id(&names[dice.roll(names.len())]),
        };
        let (kind, from, edges) = if assigned {
            (RelationKind::Assigned, "actor", &mut graph.assigned)
        } else {
            (RelationKind::Related, "instance", &mut graph.related)
        };
        // One settlement per edge: a second one would be stale.
        if !settled.insert((kind.table(), format!("{edge:?}"))) {
            continue;
        }
        let end = |kind: &str, id: &Vec<String>| RelationEndpoint {
            kind: kind.to_string(),
            id: id.clone(),
        };
        let settlement = RelationSettlement {
            kind,
            edge_id: [
                edge.source.clone(),
                edge.target.clone(),
                vec![edge.key.clone()],
            ]
            .concat(),
            key: edge.key.clone(),
            source: end(from, &edge.source),
            target: end("instance", &edge.target),
            last_changed_ns: 1,
            last_tx_ulid: "01ARZ3NDEKTSV4RRFFQ69G5FAV".into(),
        };
        if dice.roll(8) == 0 {
            store.delete_relation(&settlement).await.unwrap();
        } else {
            store.set_relation(&settlement).await.unwrap();
            edges.push(edge);
        }
    }
    names.push("doc:never".to_string());
    (graph, store, names)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_store_answers_random_graphs_like_a_plain_scan() {
    let mut dice = Dice(7);
    let (mut with_roles, mut with_edges) = (0, 0);
    for round in 0..5 {
        let (graph, store, names) = random_pair(&mut dice).await;
        let snapshot = store.graph_snapshot().await.unwrap();
        for query in [
            TriplesQuery::default(),
            query(&["t0"], &[], &[]),
            query(&["t0", "t1"], &["doc"], &["doc:k0", "doc:k2", "doc:k4"]),
        ] {
            for actor in ["u0", "u1", "u2", "u3", "never"] {
                let want = actor_triples(&graph, actor, &query, limits())
                    .await
                    .unwrap();
                let got = actor_triples(&snapshot, actor, &query, limits()).await;
                assert_eq!(got.unwrap(), want, "round {round} {actor} {query:?}");
                with_roles += usize::from(want["assignments"] != json!([]));
                with_edges += usize::from(want["relationships"] != json!([]));
            }
            // The filters work on the finished answer, whichever way it went.
            let asked = if query == TriplesQuery::default() {
                &names[..]
            } else {
                &names[..5]
            };
            for name in asked {
                let want = instance_triples(&graph, &id(name), &query, limits())
                    .await
                    .unwrap();
                let got = instance_triples(&snapshot, &id(name), &query, limits()).await;
                assert_eq!(got.unwrap(), want, "round {round} {name} {query:?}");
            }
        }
    }
    // The graphs are not empty ones that agree on nothing.
    assert!(
        with_roles > 15 && with_edges > 8,
        "{with_roles} {with_edges}"
    );
}
