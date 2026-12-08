//! Issue #948 part 1, hermetic: servers in one process, each with peers, a
//! recent store and a listener built through [`start_membership_with`] on
//! test timings. No ClickHouse.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use pulsus_config::{Config, Mode};
use pulsus_recent::members::{State, Timings, View};
use pulsus_recent::peer::{Drained, PeerConfig, Peers};
use pulsus_recent::promql::{Committed, PromqlStore, Value};
use tokio::task::JoinHandle;

use crate::serve::{recent_store_for, start_membership, start_membership_on};

fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Listeners bound by [`free_addr`] and not yet served: each address
/// stays held from the moment it is drawn, so no other test can take it.
static RESERVED: Mutex<Vec<std::net::TcpListener>> = Mutex::new(Vec::new());

/// A loopback address this process holds a listener on, kept in
/// [`RESERVED`] until a node serves on it.
fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("an ephemeral port");
    let addr = format!("127.0.0.1:{}", l.local_addr().expect("its address").port());
    RESERVED.lock().expect("reserved").push(l);
    addr
}

/// The listener [`free_addr`] holds for `addr`, taken out of [`RESERVED`].
fn take_reserved(addr: &str) -> Option<std::net::TcpListener> {
    let mut held = RESERVED.lock().expect("reserved");
    let at = held.iter().position(|l| {
        l.local_addr()
            .is_ok_and(|a| format!("127.0.0.1:{}", a.port()) == addr)
    })?;
    Some(held.swap_remove(at))
}

/// Whether `f` holds within `within`, checked every 10 ms.
async fn within(within: Duration, f: impl Fn() -> bool) -> bool {
    let until = Instant::now() + within;
    loop {
        if f() {
            return true;
        }
        if Instant::now() >= until {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The configuration of server `me` with `list` as its `PULSUS_PEERS`.
fn config(me: &str, list: &[(&str, &str)]) -> Config {
    Config {
        mode: Mode::All,
        peers: list.iter().map(|(n, a)| format!("{n}={a}")).collect(),
        peer_self: Some(me.to_string()),
        ..Config::default()
    }
}

/// One server: its peers, store and tasks, and the writer's drained flag.
struct Node {
    name: String,
    list: Vec<(String, String)>,
    store: Arc<PromqlStore>,
    peers: Arc<Peers>,
    tasks: Vec<JoinHandle<()>>,
    drained: Arc<AtomicBool>,
}

impl Node {
    /// Starts `me` from `list` (`(name, addr)`), as `run` does, on test
    /// timings.
    async fn start(me: &str, list: &[(String, String)], incarnation: Option<u64>) -> Self {
        let pairs: Vec<(&str, &str)> = list.iter().map(|(n, a)| (n.as_str(), a.as_str())).collect();
        let cfg = config(me, &pairs);
        let store = recent_store_for(&cfg).expect("the store is on");
        let drained = Arc::new(AtomicBool::new(true));
        let d = Arc::clone(&drained);
        let drained_fn: Drained = Arc::new(move || d.load(Ordering::SeqCst));
        // The address's listener, held since it was drawn; a restart binds
        // the address again.
        let own = list.iter().find(|(n, _)| n == me).map(|(_, a)| a.as_str());
        let listener = own.and_then(take_reserved).map(|l| {
            l.set_nonblocking(true).expect("nonblocking");
            tokio::net::TcpListener::from_std(l).expect("a listener")
        });
        let (peers, tasks) = start_membership_on(
            &cfg,
            Some(&store),
            None,
            None,
            drained_fn,
            &Arc::new(OnceLock::new()),
            &Arc::new(OnceLock::new()),
            Timings::for_tests(),
            incarnation,
            listener,
        )
        .await
        .expect("the listener binds")
        .expect("membership is on");
        Node {
            name: me.to_string(),
            list: list.to_vec(),
            store,
            peers,
            tasks,
            drained,
        }
    }

    /// Its call loop and listener stop.
    async fn stop(&mut self) {
        for t in self.tasks.drain(..) {
            t.abort();
            let _ = t.await;
        }
    }

    fn accepted(&self) -> bool {
        self.peers.view().accepted
    }

    fn asks(&self, name: &str) -> bool {
        self.peers.view().asked.iter().any(|a| a.name == name)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
    }
}

/// `names` at fresh loopback addresses.
fn list(names: &[&str]) -> Vec<(String, String)> {
    names.iter().map(|n| (n.to_string(), free_addr())).collect()
}

fn sub(all: &[(String, String)], names: &[&str]) -> Vec<(String, String)> {
    all.iter()
        .filter(|(n, _)| names.contains(&n.as_str()))
        .cloned()
        .collect()
}

/// A, B and C with `{a,b,c}`, accepted; and `all`, their addresses and
/// D's.
async fn three() -> (Vec<Node>, Vec<(String, String)>) {
    let all = list(&["a", "b", "c", "d"]);
    let abc = sub(&all, &["a", "b", "c"]);
    let mut nodes = Vec::new();
    for n in ["a", "b", "c"] {
        nodes.push(Node::start(n, &abc, None).await);
    }
    assert!(
        within(Duration::from_secs(3), || nodes.iter().all(Node::accepted)).await,
        "A, B and C accepted"
    );
    (nodes, all)
}

/// Every view `f` is called with, kept in order.
fn record(peers: &Peers) -> Arc<Mutex<Vec<View>>> {
    let seen: Arc<Mutex<Vec<View>>> = Arc::default();
    let s = Arc::clone(&seen);
    peers.on_view(Arc::new(move |v: &View| {
        s.lock().expect("views").push(v.clone())
    }));
    seen
}

/// **C1**: lost replies. D's join is merged by A, B and C while their
/// replies to it are dropped; D stays unready (row 7) until a reply comes,
/// and is accepted once they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1_lost_replies_are_repaired_by_the_next_call() {
    let (abc, all) = three().await;
    for n in &abc {
        n.peers.drop_replies_to("d", true);
    }
    let d = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_millis(500), || abc
            .iter()
            .all(|n| n.asks("d")))
        .await,
        "A, B and C ask d"
    );
    let row7 = || {
        d.peers
            .ready_reason(wall_ms())
            .is_some_and(|r| r.starts_with("cluster: waiting for "))
    };
    assert!(
        within(Duration::from_millis(500), row7).await,
        "D is unready on row 7: {:?}",
        d.peers.ready_reason(wall_ms())
    );
    assert!(!d.accepted(), "D accepted with no reply");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!d.accepted(), "D accepted with no reply after 1 s");
    for n in &abc {
        n.peers.drop_replies_to("d", false);
    }
    assert!(
        within(Duration::from_millis(500), || d.accepted()).await,
        "D accepted once the replies come: {:?}",
        d.peers.ready_reason(wall_ms())
    );
}

/// **C1b**: fan-out. D reaches A only; A sends the changed map to B and C.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1b_the_member_called_passes_the_join_on() {
    let (abc, all) = three().await;
    for n in &abc {
        n.peers.pulls(false);
    }
    // Calls already sent finish before the record is read.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let from_a_with_d = |n: &Node| {
        n.peers
            .received()
            .iter()
            .any(|(from, names)| from == "a" && names.iter().any(|x| x == "d"))
    };
    for n in &abc[1..] {
        assert!(
            !from_a_with_d(n),
            "{}: a call from a holding d before the join",
            n.name
        );
    }
    let mut cfg = PeerConfig::new("d", all.clone(), None, "test");
    cfg.timings = Timings::for_tests();
    let d = Peers::new(PeerConfig {
        build: abc[0].peers.own().build,
        ..cfg
    });
    d.block_outbound("b");
    d.block_outbound("c");
    let _d_loop = d.spawn_pull();
    for n in &abc[1..] {
        assert!(
            within(Duration::from_secs(1), || from_a_with_d(n)).await,
            "{}: no call from a holding d",
            n.name
        );
    }
}

/// **C2**: a restarted server stays asked. D comes back with another
/// incarnation, above and below the old one; every view keeps `d` active,
/// and every member ends at D's new incarnation one epoch higher.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c2_a_restarted_server_stays_asked() {
    for new_inc in [9u64, 2] {
        let (abc, all) = three().await;
        let mut d = Node::start("d", &all, Some(5)).await;
        assert!(
            within(Duration::from_secs(1), || d.accepted()
                && abc.iter().all(|n| n.asks("d")))
            .await,
            "D accepted and asked"
        );
        assert!(
            within(Duration::from_secs(1), || abc.iter().all(|n| n
                .peers
                .member("d")
                .is_some_and(|e| e.incarnation == 5)))
            .await,
            "every member holds D at 5"
        );
        let old_epoch = abc[0].peers.member("d").expect("d").epoch;
        let views: Vec<_> = abc.iter().map(|n| record(&n.peers)).collect();
        d.stop().await;
        let d2 = Node::start("d", &d.list, Some(new_inc)).await;
        let settled = within(Duration::from_millis(500), || {
            d2.accepted()
                && abc.iter().all(|n| {
                    n.peers
                        .member("d")
                        .is_some_and(|e| e.incarnation == new_inc && e.epoch == old_epoch + 1)
                })
        })
        .await;
        assert!(
            settled,
            "new incarnation {new_inc}: members hold {:?}, D accepted {}",
            abc.iter().map(|n| n.peers.member("d")).collect::<Vec<_>>(),
            d2.accepted()
        );
        for (n, seen) in abc.iter().zip(&views) {
            let seen = seen.lock().expect("views");
            assert!(!seen.is_empty(), "{}: no view recorded", n.name);
            for v in seen.iter() {
                assert!(
                    v.asked.iter().any(|a| a.name == "d"),
                    "{}: a view without d",
                    n.name
                );
            }
        }
        drop(d);
    }
}

/// **C3**: graceful leave. D stays asked until it is `left`, which needs
/// the drain, a drained writer and its newest stamp out of the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c3_a_graceful_leave_is_asked_until_it_is_left() {
    let (abc, all) = three().await;
    let d = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_secs(1), || d.accepted()
            && abc.iter().all(|n| n.asks("d")))
        .await,
        "D accepted and asked"
    );
    // Each view of A's that lacks d, and whether D was left when it came.
    let early: Arc<Mutex<Vec<bool>>> = Arc::default();
    {
        let (early, dp) = (Arc::clone(&early), Arc::clone(&d.peers));
        abc[0].peers.on_view(Arc::new(move |v: &View| {
            if !v.asked.iter().any(|a| a.name == "d") {
                early
                    .lock()
                    .expect("early")
                    .push(dp.own().state == State::Left);
            }
        }));
    }
    d.drained.store(false, Ordering::SeqCst);
    let row_at = wall_ms();
    d.store.commit(&[Committed {
        tenant: "t",
        received_ms: row_at,
        fingerprint: pulsus_model::Fingerprint::from_raw(1),
        name_prefix: 0,
        unix_milli: row_at,
        value: Value::Float(1.0f64.to_bits()),
    }]);
    let left_at = Arc::new(Mutex::new(None::<i64>));
    let began = wall_ms();
    let answer = d.peers.leave(None).await;
    assert_eq!(answer.status, 202, "leave: {:?}", answer.body);
    assert_eq!(d.peers.own().state, State::Leaving);
    // Past the drain and the window, but not drained.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        d.peers.own().state,
        State::Leaving,
        "left while not drained"
    );
    let drained_at = wall_ms();
    d.drained.store(true, Ordering::SeqCst);
    {
        let left_at = Arc::clone(&left_at);
        let dp = Arc::clone(&d.peers);
        assert!(
            within(Duration::from_secs(1), move || {
                let left = dp.own().state == State::Left;
                if left {
                    left_at.lock().expect("at").get_or_insert(wall_ms());
                }
                left
            })
            .await,
            "D left"
        );
    }
    let left_at = left_at.lock().expect("at").expect("seen");
    assert!(left_at >= drained_at, "left before drained");
    assert!(left_at >= began + 500, "left before the drain");
    assert!(left_at >= row_at + 1_000, "left with its row in the window");
    assert!(
        within(Duration::from_millis(500), || !abc[0].asks("d")).await,
        "A still asks d"
    );
    let early = early.lock().expect("early");
    assert!(!early.is_empty(), "no view of A's without d");
    assert!(
        early.iter().all(|left| *left),
        "a view of A's dropped d before D was left"
    );
}

/// **C4**: operator removal of a stopped server. Refused `409` while it
/// answered within `SUSPECT_MS`, then `202` and `left` everywhere; D comes
/// back active at a higher epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4_an_operator_removes_a_stopped_server() {
    let (abc, all) = three().await;
    let mut d = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_secs(1), || d.accepted()
            && abc.iter().all(|n| n.asks("d")))
        .await,
        "D accepted and asked"
    );
    assert!(
        within(Duration::from_secs(1), || abc[0].peers.last_ok_ms("d") > 0).await,
        "A never heard from D"
    );
    d.stop().await;
    // A call in flight when D stopped has ended by now.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let l = abc[0].peers.last_ok_ms("d");
    assert!(l > 0, "A heard from D");
    let a = &abc[0].peers;
    let wait = |at: i64| async move {
        let left = at - wall_ms();
        if left > 0 {
            tokio::time::sleep(Duration::from_millis(left as u64)).await;
        }
    };
    wait(l + 100).await;
    let first = a.leave(Some("d")).await;
    assert_eq!(first.status, 409, "first: {:?}", first.body);
    let text = first.body.to_string();
    assert!(
        text.contains(&(l + 300).to_string()),
        "the retry time {} in {text}",
        l + 300
    );
    wait(l + 350).await;
    let second = a.leave(Some("d")).await;
    assert_eq!(second.status, 202, "second: {:?}", second.body);
    assert!(
        within(Duration::from_millis(500), || abc.iter().all(|n| n
            .peers
            .member("d")
            .is_some_and(|e| e.state == State::Left)))
        .await,
        "every map shows d left: {:?}",
        abc.iter().map(|n| n.peers.member("d")).collect::<Vec<_>>()
    );
    let removed = a.member("d").expect("d").removed_ms.expect("removed");
    assert_eq!(a.view().floor_ms, removed, "the floor is the removal time");
    let left_epoch = a.member("d").expect("d").epoch;
    let d2 = Node::start("d", &d.list, None).await;
    assert!(
        within(Duration::from_secs(1), || abc.iter().all(|n| n
            .peers
            .member("d")
            .is_some_and(
                |e| e.state == State::Active && e.epoch > left_epoch
            )))
        .await,
        "D active again above epoch {left_epoch}: {:?}",
        abc.iter().map(|n| n.peers.member("d")).collect::<Vec<_>>()
    );
    drop(d2);
}

/// A running member asked to leave by an operator on another member
/// leaves gracefully: the member forwards the call, and decodes the gzipped
/// answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4b_an_operator_asks_a_running_server_to_leave() {
    let (abc, all) = three().await;
    let d = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_secs(1), || d.accepted()
            && abc[0].peers.last_ok_ms("d") > 0)
        .await,
        "D accepted and answering A"
    );
    let answer = abc[0].peers.leave(Some("d")).await;
    assert_eq!(answer.status, 202, "forwarded: {:?}", answer.body);
    assert_eq!(answer.body["state"], "leaving", "{:?}", answer.body);
    assert_eq!(d.peers.own().state, State::Leaving, "D leaves");
}

/// **C5**: a single server runs membership, through `start_membership`
/// exactly as `run` calls it, is accepted at its first tick, and a second
/// server joins it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c5_a_single_server_runs_membership_and_grows() {
    // `start_membership` binds the configured address itself, so the held
    // listener is let go just before; another address is drawn when the
    // port was taken in between.
    let mut attempt = 0;
    let (a_addr, started) = loop {
        attempt += 1;
        let a_addr = free_addr();
        let dir = std::env::temp_dir().join(format!("pulsus-c5-{}-{attempt}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a directory");
        let path = dir.join("c5.yaml");
        std::fs::write(
            &path,
            format!("mode: all\npeers: [\"a={a_addr}\"]\npeer_self: a\n"),
        )
        .expect("the file");
        let cfg = pulsus_config::parse(Some(&path), None).expect("parses");
        pulsus_config::validate(&cfg).expect("validates");
        let _ = std::fs::remove_dir_all(&dir);
        let store = recent_store_for(&cfg).expect("the store is on");
        drop(take_reserved(&a_addr));
        match start_membership(
            &cfg,
            Some(&store),
            None,
            None,
            Arc::new(|| true),
            &Arc::new(OnceLock::new()),
            &Arc::new(OnceLock::new()),
        )
        .await
        {
            Ok(started) => break (a_addr, started),
            Err(e) if attempt < 5 => eprintln!("{a_addr}: {e}; another address"),
            Err(e) => panic!("binds: {e}"),
        }
    };
    let Some((a, _tasks)) = started else {
        panic!("a single server runs no membership");
    };
    assert!(
        std::net::TcpStream::connect(&a_addr).is_ok(),
        "the listener is bound"
    );
    assert!(
        within(Duration::from_millis(500), || a.view().accepted).await,
        "A accepted at its first tick: {:?}",
        a.ready_reason(wall_ms())
    );
    let ad = vec![
        ("a".to_string(), a_addr.clone()),
        ("d".to_string(), free_addr()),
    ];
    let d = Node::start("d", &ad, None).await;
    assert!(
        within(Duration::from_secs(1), || d.accepted() && a.view().accepted).await,
        "both accepted: D {:?}",
        d.peers.ready_reason(wall_ms())
    );
    assert!(
        within(Duration::from_secs(3), || a
            .view()
            .asked
            .iter()
            .any(|x| x.name == "d"))
        .await,
        "A asks d"
    );
}

/// **C6**: `/ready`'s membership rows, in order, from `membership_ready`,
/// `readiness_with` and `/ready` through the router.
#[tokio::test]
async fn c6_readiness_rows() {
    use crate::ops::{PING_ANSWERED, membership_ready, readiness_with};
    use pulsus_recent::members::Members;
    let t = wall_ms();
    let peers = |me: &str, names: &[&str]| {
        let list = names
            .iter()
            .map(|n| (n.to_string(), "127.0.0.1:1".to_string()))
            .collect();
        let mut cfg = PeerConfig::new(me, list, None, "test");
        cfg.timings = Timings::for_tests();
        Peers::new(cfg)
    };
    let row = |p: &Peers| membership_ready(Some(p), t).err();
    // Row 4: left.
    let left = peers("a", &["a"]);
    left.with_members(|m: &mut Members| {
        m.begin_leave(t - 2_000).expect("begins");
        m.tick(t - 1_000, None, true);
    })
    .expect("seam");
    assert_eq!(row(&left).as_deref(), Some("cluster: left"), "row 4");
    // Row 5: leaving.
    let leaving = peers("a", &["a"]);
    leaving
        .with_members(|m: &mut Members| m.begin_leave(t).expect("begins"))
        .expect("seam");
    assert_eq!(row(&leaving).as_deref(), Some("cluster: leaving"), "row 5");
    // Row 6: no quorum.
    let alone = peers("a", &["a", "b", "c"]);
    assert_eq!(
        row(&alone).as_deref(),
        Some("cluster: joining, 1 of 3 configured names are members"),
        "row 6"
    );
    // Row 7: b is a member that does not list this server.
    let waiting = peers("a", &["a", "b", "c"]);
    waiting
        .with_members(|m: &mut Members| {
            let mut b = m.own().clone();
            b.name = "b".to_string();
            b.addr = "127.0.0.1:2".to_string();
            b.incarnation = 99;
            Members::merge(m, &[b], t);
            m.tick(t, None, true);
        })
        .expect("seam");
    assert_eq!(
        row(&waiting).as_deref(),
        Some("cluster: waiting for b to list this server"),
        "row 7"
    );
    // Row 8: before the first tick.
    let fresh = peers("a", &["a"]);
    assert_eq!(row(&fresh).as_deref(), Some("cluster: joining"), "row 8");
    // Accepted.
    fresh
        .with_members(|m: &mut Members| m.tick(t, None, true))
        .expect("seam");
    assert_eq!(row(&fresh), None, "accepted");
    assert_eq!(membership_ready(None, t), Ok(()), "membership off");
    // The order: the ping and the label cache come first.
    let r = readiness_with(async { Ok(()) }, None, Some(&leaving)).await;
    assert_eq!(r, Err("cluster: leaving".to_string()), "readiness_with");
    let r = readiness_with(
        async { Err(pulsus_clickhouse::ChError::Connect("refused".to_string())) },
        None,
        Some(&leaving),
    )
    .await;
    assert!(
        r.expect_err("unready")
            .starts_with("clickhouse ping failed")
    );
    // `/ready` through the router.
    PING_ANSWERED.with(|c| c.set(true));
    let state = crate::app::test_state_with_recent(&leaving);
    let app = crate::ops::router_for_tests(state);
    let resp = tower::ServiceExt::oneshot(
        app,
        axum::http::Request::get("/ready")
            .body(axum::body::Body::empty())
            .expect("a request"),
    )
    .await
    .expect("a response");
    PING_ANSWERED.with(|c| c.set(false));
    assert_eq!(resp.status(), 503);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("the body");
    assert_eq!(&body[..], b"cluster: leaving", "/ready's body");
}

/// The member `node` copies its label cache from, by name, at `now`;
/// `None` when it reads ClickHouse itself.
fn label_source_of(node: &Node, now: i64) -> Option<String> {
    let view = node.peers.view();
    pulsus_recent::members::label_source(&view, &node.name, now).map(|i| view.asked[i].name.clone())
}

/// **P2 (issue #946, addendum 3).** A lists `b,a` and B lists `a,b`: the
/// order of the lists plays no part, and only A reads ClickHouse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_lists_in_different_orders_pick_one_source() {
    let all = list(&["a", "b"]);
    let (a_at, b_at) = (all[0].clone(), all[1].clone());
    let a = Node::start("a", &[b_at.clone(), a_at.clone()], None).await;
    let b = Node::start("b", &[a_at, b_at], None).await;
    let settled = within(Duration::from_secs(3), || {
        let now = wall_ms();
        a.accepted()
            && b.accepted()
            && label_source_of(&b, now).as_deref() == Some("a")
            && label_source_of(&a, now).is_none()
    })
    .await;
    let now = wall_ms();
    assert!(
        settled,
        "A's source {:?}, B's source {:?}",
        label_source_of(&a, now),
        label_source_of(&b, now)
    );
}

/// **P3 (issue #946, addendum 3).** C lists only B and joins through it;
/// once accepted, its source is A, which no list of C's names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_in_no_list_follows_by_name() {
    let all = list(&["a", "b", "c"]);
    let ab = sub(&all, &["a", "b"]);
    let a = Node::start("a", &ab, None).await;
    let b = Node::start("b", &ab, None).await;
    assert!(
        within(Duration::from_secs(3), || a.accepted() && b.accepted()).await,
        "A and B accepted"
    );
    let c = Node::start("c", &sub(&all, &["b", "c"]), None).await;
    let settled = within(Duration::from_secs(3), || {
        let now = wall_ms();
        c.accepted()
            && label_source_of(&c, now).as_deref() == Some("a")
            && label_source_of(&a, now).is_none()
    })
    .await;
    let now = wall_ms();
    assert!(
        settled,
        "C accepted {}, C's source {:?}, A's source {:?}",
        c.accepted(),
        label_source_of(&c, now),
        label_source_of(&a, now)
    );
}
