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
    async fn alive(&self, kind: FactKind, id: &[String]) -> Result<Option<bool>, String> {
        self.read(
            self.facts
                .get(&(kind == FactKind::Actor, id.to_vec()))
                .copied(),
        )
    }
    async fn live(&self, kind: FactKind) -> Result<HashSet<Vec<String>>, String> {
        self.read(
            self.facts
                .iter()
                .filter(|((actor, _), live)| *actor == (kind == FactKind::Actor) && **live)
                .map(|((_, id), _)| id.clone())
                .collect(),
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
async fn a_walk_makes_one_read_per_instance_and_a_few_more() {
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
    // The user, its roles, the live instances, the folder and its content.
    assert_eq!(graph.reads.load(Ordering::Relaxed), 104);
}

/// The answer of the loopback over the graph, as OPA gets it.
async fn served(graph: Graph, path: &str) -> (u16, String) {
    use tower::ServiceExt as _;
    let store = std::sync::Arc::new(EdgeStore::open_in_memory().await.unwrap());
    let source = crate::store::StoreSource::over(store, std::sync::Arc::new(graph));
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
