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
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("an ephemeral port");
    let addr = format!(
        "127.0.0.1:{}",
        listener.local_addr().expect("its address").port()
    );
    RESERVED.lock().expect("reserved").push(listener);
    addr
}

/// The listener [`free_addr`] holds for `addr`, taken out of [`RESERVED`].
fn take_reserved(addr: &str) -> Option<std::net::TcpListener> {
    let mut held = RESERVED.lock().expect("reserved");
    let at = held.iter().position(|listener| {
        listener
            .local_addr()
            .is_ok_and(|a| format!("127.0.0.1:{}", a.port()) == addr)
    })?;
    Some(held.swap_remove(at))
}

/// Whether `holds` is true within `within`, checked every 10 ms.
async fn within(within: Duration, holds: impl Fn() -> bool) -> bool {
    let until = Instant::now() + within;
    loop {
        if holds() {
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
        Self::start_on(me, list, incarnation, Timings::for_tests()).await
    }

    /// [`Node::start`] on `timings`.
    async fn start_on(
        me: &str,
        list: &[(String, String)],
        incarnation: Option<u64>,
        timings: Timings,
    ) -> Self {
        let pairs: Vec<(&str, &str)> = list.iter().map(|(n, a)| (n.as_str(), a.as_str())).collect();
        let cfg = config(me, &pairs);
        let store = recent_store_for(&cfg).expect("the store is on");
        let drained = Arc::new(AtomicBool::new(true));
        let drained_flag = Arc::clone(&drained);
        let drained_fn: Drained = Arc::new(move || drained_flag.load(Ordering::SeqCst));
        // The address's listener, held since it was drawn; a restart binds
        // the address again.
        let own = list.iter().find(|(n, _)| n == me).map(|(_, a)| a.as_str());
        let listener = own.and_then(take_reserved).map(|reserved| {
            reserved.set_nonblocking(true).expect("nonblocking");
            tokio::net::TcpListener::from_std(reserved).expect("a listener")
        });
        let (peers, tasks) = start_membership_on(
            &cfg,
            Some(&store),
            None,
            None,
            drained_fn,
            &Arc::new(OnceLock::new()),
            &Arc::new(OnceLock::new()),
            timings,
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

    /// Its call loop and listener stop, and so does every connection the
    /// listener took: each has a task of its own, which can answer for a
    /// while after the listener is gone, and holds the peers until it ends.
    async fn stop(&mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
        let ended = || Arc::strong_count(&self.peers) == 1;
        assert!(
            within(Duration::from_secs(20), ended).await,
            "{} still answers: {} hold its peers",
            self.name,
            Arc::strong_count(&self.peers)
        );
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
        for task in &self.tasks {
            task.abort();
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

/// Until every one of `nodes` holds every other, and has had an answer
/// from it since: each then knows that the others know all.
async fn settled(nodes: &[Node]) {
    const LONG: Duration = Duration::from_secs(20);
    let others = |node: &Node| node.peers.view().asked.len() + 1 == nodes.len();
    assert!(
        within(LONG, || nodes.iter().all(others)).await,
        "every map holds every server"
    );
    settled_but("", nodes).await;
}

/// Until every one of `nodes` has had an answer, sent from now on, from
/// every server it asks but `dead`.
async fn settled_but(dead: &str, nodes: &[Node]) {
    const LONG: Duration = Duration::from_secs(20);
    let since = wall_ms() + Timings::for_tests().call_timeout.as_millis() as i64;
    let told = || {
        nodes.iter().all(|node| {
            let view = node.peers.view();
            let mut names = view.asked.iter().map(|asked| &asked.name);
            names.all(|name| name == dead || node.peers.last_ok_ms(name) > since)
        })
    };
    assert!(within(LONG, told).await, "every server has answered since");
}

/// A, B and C with `{a,b,c}`, accepted; and `all`, their addresses and
/// D's.
async fn three() -> (Vec<Node>, Vec<(String, String)>) {
    let all = list(&["a", "b", "c", "d"]);
    let abc = sub(&all, &["a", "b", "c"]);
    let mut nodes = Vec::new();
    for name in ["a", "b", "c"] {
        nodes.push(Node::start(name, &abc, None).await);
    }
    assert!(
        within(Duration::from_secs(3), || nodes.iter().all(Node::accepted)).await,
        "A, B and C accepted"
    );
    settled(&nodes).await;
    (nodes, all)
}

/// Every view `f` is called with, kept in order.
fn record(peers: &Peers) -> Arc<Mutex<Vec<View>>> {
    let seen: Arc<Mutex<Vec<View>>> = Arc::default();
    let views = Arc::clone(&seen);
    peers.on_view(Arc::new(move |v: &View| {
        views.lock().expect("views").push(v.clone())
    }));
    seen
}

/// **C1**: lost replies. D's join is merged by A, B and C while their
/// replies to it are dropped; D stays unready (row 7) until a reply comes,
/// and is accepted once they do.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1_lost_replies_are_repaired_by_the_next_call() {
    let (abc, all) = three().await;
    for node in &abc {
        node.peers.drop_replies_to("d", true);
    }
    let joined = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_millis(500), || abc
            .iter()
            .all(|n| n.asks("d")))
        .await,
        "A, B and C ask d"
    );
    let row7 = || {
        joined
            .peers
            .ready_reason(wall_ms())
            .is_some_and(|r| r.starts_with("cluster: waiting for "))
    };
    assert!(
        within(Duration::from_millis(500), row7).await,
        "D is unready on row 7: {:?}",
        joined.peers.ready_reason(wall_ms())
    );
    assert!(!joined.accepted(), "D accepted with no reply");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!joined.accepted(), "D accepted with no reply after 1 s");
    for node in &abc {
        node.peers.drop_replies_to("d", false);
    }
    assert!(
        within(Duration::from_millis(500), || joined.accepted()).await,
        "D accepted once the replies come: {:?}",
        joined.peers.ready_reason(wall_ms())
    );
}

/// **C1b**: fan-out. D reaches A only; A sends the changed map to B and C.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c1b_the_member_called_passes_the_join_on() {
    let (abc, all) = three().await;
    for node in &abc {
        node.peers.pulls(false);
    }
    // Calls already sent finish before the record is read.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let from_a_with_d = |node: &Node| {
        node.peers
            .received()
            .iter()
            .any(|(from, names)| from == "a" && names.iter().any(|x| x == "d"))
    };
    for node in &abc[1..] {
        assert!(
            !from_a_with_d(node),
            "{}: a call from a holding d before the join",
            node.name
        );
    }
    let mut cfg = PeerConfig::new("d", all.clone(), None, "test");
    cfg.timings = Timings::for_tests();
    let joined = Peers::new(PeerConfig {
        build: abc[0].peers.own().build,
        ..cfg
    });
    joined.block_outbound("b");
    joined.block_outbound("c");
    let _d_loop = joined.spawn_pull();
    for node in &abc[1..] {
        assert!(
            within(Duration::from_secs(1), || from_a_with_d(node)).await,
            "{}: no call from a holding d",
            node.name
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
        let mut joined = Node::start("d", &all, Some(5)).await;
        assert!(
            within(Duration::from_secs(20), || joined.accepted()
                && abc.iter().all(|n| n.asks("d")))
            .await,
            "D accepted and asked"
        );
        assert!(
            within(Duration::from_secs(20), || abc.iter().all(|node| node
                .peers
                .member("d")
                .is_some_and(|e| e.incarnation == 5)))
            .await,
            "every member holds D at 5"
        );
        let old_epoch = abc[0].peers.member("d").expect("d").epoch;
        let views: Vec<_> = abc.iter().map(|n| record(&n.peers)).collect();
        joined.stop().await;
        let d2 = Node::start("d", &joined.list, Some(new_inc)).await;
        let settled = within(Duration::from_secs(20), || {
            d2.accepted()
                && abc.iter().all(|node| {
                    node.peers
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
        for (node, seen) in abc.iter().zip(&views) {
            let seen = seen.lock().expect("views");
            assert!(!seen.is_empty(), "{}: no view recorded", node.name);
            for view in seen.iter() {
                assert!(
                    view.asked.iter().any(|a| a.name == "d"),
                    "{}: a view without d",
                    node.name
                );
            }
        }
        drop(joined);
    }
}

/// **C3**: graceful leave. D stays asked until it is `left`, which needs
/// the drain, a drained writer and its newest stamp out of the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c3_a_graceful_leave_is_asked_until_it_is_left() {
    let (abc, all) = three().await;
    let joined = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_secs(1), || joined.accepted()
            && abc.iter().all(|n| n.asks("d")))
        .await,
        "D accepted and asked"
    );
    // Each view of A's that lacks d, and whether D was left when it came.
    let early: Arc<Mutex<Vec<bool>>> = Arc::default();
    {
        let (early, dp) = (Arc::clone(&early), Arc::clone(&joined.peers));
        abc[0].peers.on_view(Arc::new(move |view: &View| {
            if !view.asked.iter().any(|a| a.name == "d") {
                early
                    .lock()
                    .expect("early")
                    .push(dp.own().state == State::Left);
            }
        }));
    }
    joined.drained.store(false, Ordering::SeqCst);
    let row_at = wall_ms();
    joined.store.commit(&[Committed {
        tenant: "t",
        received_ms: row_at,
        fingerprint: pulsus_model::Fingerprint::from_raw(1),
        name_prefix: 0,
        unix_milli: row_at,
        value: Value::Float(1.0f64.to_bits()),
    }]);
    let left_at = Arc::new(Mutex::new(None::<i64>));
    let began = wall_ms();
    let answer = joined.peers.leave(None).await;
    assert_eq!(answer.status, 202, "leave: {:?}", answer.body);
    assert_eq!(joined.peers.own().state, State::Leaving);
    // Past the drain and the window, but not drained.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        joined.peers.own().state,
        State::Leaving,
        "left while not drained"
    );
    let drained_at = wall_ms();
    joined.drained.store(true, Ordering::SeqCst);
    {
        let left_at = Arc::clone(&left_at);
        let dp = Arc::clone(&joined.peers);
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
    // The view is in use a moment before the hook has seen it.
    let seen = || !early.lock().expect("early").is_empty();
    assert!(
        within(Duration::from_secs(20), seen).await,
        "no view of A's without d"
    );
    let early = early.lock().expect("early");
    assert!(
        early.iter().all(|left| *left),
        "a view of A's dropped d before D was left"
    );
}

/// **C4**: an operator removes a stopped server: `202`, `left` on every
/// other member, and the floor the removal sets. Started again, it is
/// active above the removal. No clock margin: the operator retries until
/// the server has been silent long enough, as the API says to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4_an_operator_removes_a_stopped_server() {
    const LONG: Duration = Duration::from_secs(20);
    // The members never remove a server themselves here.
    let timings = Timings {
        fail_ms: 3_600_000,
        ..Timings::for_tests()
    };
    let all = list(&["a", "b", "c", "d"]);
    let mut nodes = Vec::new();
    for name in ["a", "b", "c", "d"] {
        nodes.push(Node::start_on(name, &all, None, timings).await);
    }
    assert!(
        within(LONG, || nodes.iter().all(Node::accepted)).await,
        "all accepted"
    );
    let mut stopped = nodes.pop().expect("D");
    stopped.stop().await;
    let first = &nodes[0].peers;
    let until = Instant::now() + LONG;
    loop {
        let answer = first.leave(Some("d")).await;
        if answer.status == 202 && answer.body["state"] == "left" {
            break;
        }
        assert_eq!(answer.status, 409, "{:?}", answer.body);
        assert!(Instant::now() < until, "never removed: {:?}", answer.body);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        within(LONG, || nodes
            .iter()
            .all(|node| state_in(node, "d") == Some(State::Left)))
        .await,
        "every map shows d left"
    );
    let gone = first.member("d").expect("d");
    assert_eq!(first.view().floor_ms, gone.removed_ms.expect("removed"));
    let again = Node::start_on("d", &all, None, timings).await;
    assert!(
        within(LONG, || nodes.iter().all(|node| node
            .peers
            .member("d")
            .is_some_and(
                |held| held.state == State::Active && held.epoch > gone.epoch
            )))
        .await,
        "d active again"
    );
    drop(again);
}

/// **C4a**: a server that answered a moment ago and does not answer now is
/// not removed: `409`, with the time to retry after.
#[tokio::test]
async fn c4a_a_removal_too_soon_says_when_to_retry() {
    let list = ["a", "d"]
        .iter()
        .map(|name| (name.to_string(), "127.0.0.1:1".to_string()))
        .collect();
    let mut cfg = PeerConfig::new("a", list, None, "test");
    cfg.timings = Timings::for_tests();
    // The system clock was set by 10 minutes since the start, either way.
    for ahead in [-600_000, 600_000] {
        let peers = Peers::new(cfg.clone());
        peers.steady_ahead(ahead);
        // Its last answer, a minute ahead of the clock: no wait ends it.
        let answered = peers.now_ms() + 60_000;
        let hear = |at: i64| {
            peers.with_members(|held| {
                let mut entry = held.own().clone();
                entry.name = "d".to_string();
                entry.incarnation = 99;
                let reply = pulsus_recent::members::Reply {
                    name: "d".to_string(),
                    build: "test".to_string(),
                    incarnation: 99,
                    version: 0,
                    accepted: true,
                    store_from_ms: 0,
                    unheard: Vec::new(),
                    members: vec![entry],
                };
                held.observe_reply(&reply, at)
            })
        };
        hear(answered);
        let answer = peers.leave(Some("d")).await;
        assert_eq!(answer.status, 409, "{:?}", answer.body);
        let text = answer.body["error"].as_str().expect("an error");
        let retry_at = text
            .strip_prefix("d did not answer; if it is stopped, retry after ")
            .and_then(|number| number.parse::<i64>().ok())
            .expect(text);
        // Two clocks are read: a millisecond or two apart.
        let at = answered - ahead + 300;
        assert!((retry_at - at).abs() < 100, "{text}");
        assert_eq!(peers.member("d").expect("d").state, State::Active);
        // Silent for longer than 300 ms: removed.
        hear(peers.now_ms() - 1_000);
        assert_eq!(peers.leave(Some("d")).await.status, 202, "{ahead}");
        assert_eq!(peers.member("d").expect("d").state, State::Left);
    }
}

/// **C16**: a leave lasts its 500 ms, whichever way the system clock was set
/// since the start.
#[tokio::test]
async fn c16_a_leave_lasts_its_time_after_a_correction() {
    for ahead in [-600_000, 600_000] {
        let list = vec![("a".to_string(), "127.0.0.1:1".to_string())];
        let mut cfg = PeerConfig::new("a", list, None, "test");
        cfg.timings = Timings::for_tests();
        let peers = Peers::new(cfg);
        peers.steady_ahead(ahead);
        let before = peers.now_ms();
        assert_eq!(peers.leave(None).await.status, 202);
        let after = peers.now_ms();
        for (at, state) in [(before + 499, State::Leaving), (after + 500, State::Left)] {
            peers.with_members(|held| held.tick(at, None, true));
            assert_eq!(peers.own().state, state, "{ahead}");
        }
    }
}

/// **C12**: a server's clock is set 10 minutes forward, then back. It stays
/// ready, each other member stays fresh, and nobody is removed; what it
/// tells an operator is in the corrected time. After that a dead server is
/// removed and a leave ends as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c12_a_clock_correction_changes_no_membership() {
    const LONG: Duration = Duration::from_secs(20);
    let (mut nodes, _) = three().await;
    let first = Arc::clone(&nodes[0].peers);
    for step in [600_000, -600_000] {
        first.step_wall(step);
        // Long enough for both directions of every pair, and for a tick.
        let since = first.now_ms() + 500;
        let well = || {
            let now = first.now_ms();
            nodes.iter().all(|node| {
                let mut others = nodes.iter().filter(|other| other.name != node.name);
                let view = node.peers.view();
                others.all(|other| node.peers.last_ok_ms(&other.name) > since)
                    && node.peers.ready_reason(now).is_none()
                    && view.asked.len() == 2
                    && view.fresh(now)
                    && node.peers.with_members(|held| held.unheard(now).is_empty()) == Some(true)
            })
        };
        assert!(
            within(LONG, well).await,
            "{step}: {}",
            first.cluster(first.now_ms())
        );
        let shown = first.cluster(first.now_ms());
        let of_b = shown["members"][1]["last_ok_ms"].as_i64().expect("a time");
        let behind = wall_ms() + step - of_b;
        assert!((-100..5_000).contains(&behind), "{step}: {behind} ms ago");
    }
    // With the clock back: a server that dies is still missed, and a leave
    // still ends.
    nodes.pop().expect("C").stop().await;
    let removed = || nodes.iter().all(|node| !node.asks("c"));
    assert!(within(LONG, removed).await, "c is removed");
    assert_eq!(first.leave(None).await.status, 202);
    let left = || first.own().state == State::Left;
    assert!(within(LONG, left).await, "the leave ends");
}

/// **C13**: what a server says in its answers of who is silent is on the
/// steady clock too, whichever way its clock was set.
#[tokio::test]
async fn c13_an_answer_names_the_silent_after_a_correction() {
    let list = ["a", "b", "d"]
        .iter()
        .map(|name| (name.to_string(), "127.0.0.1:1".to_string()))
        .collect();
    let mut cfg = PeerConfig::new("a", list, None, "test");
    cfg.timings = Timings::for_tests();
    let peers = Peers::new(cfg);
    let entry_of = |name: &str| pulsus_recent::members::Entry {
        name: name.to_string(),
        ..peers.own()
    };
    let (long_ago, silent) = (peers.now_ms() - 60_000, entry_of("d"));
    peers.with_members(|held| held.on_call("d", &[silent], long_ago));
    for step in [-600_000, 600_000] {
        peers.step_wall(step);
        let call = pulsus_recent::members::CallBody {
            from: "b".to_string(),
            members: vec![entry_of("b")],
        };
        let body = pulsus_recent::wire::gzip(&serde_json::to_vec(&call).expect("a call"));
        let answer = peers.handle_call(&body).await.expect("200");
        let raw = pulsus_recent::wire::gunzip(&answer, 1 << 16).expect("an answer");
        let reply: pulsus_recent::members::Reply = serde_json::from_slice(&raw).expect("a reply");
        assert_eq!(reply.unheard, ["d"], "{step}");
    }
}

/// **C15**: `/ready` and the admin API's member list take a member's silence
/// on the members' clock, whichever way the system clock was set.
#[tokio::test]
async fn c15_a_clock_correction_changes_no_page() {
    use crate::ops::PING_ANSWERED;
    use tower::ServiceExt;
    for (ahead, age, ready) in [
        (-600_000, 1_000, true),
        (600_000, 1_000, true),
        (-600_000, 11_000, false),
        (600_000, 11_000, false),
    ] {
        let list = list(&["a", "b", "c"]);
        let peers = Peers::new(PeerConfig::new("a", list, None, "test"));
        peers.steady_ahead(ahead);
        let answered = peers.now_ms() - age;
        peers.with_members(|held| {
            let entry_of = |name: &str| pulsus_recent::members::Entry {
                name: name.to_string(),
                ..held.own().clone()
            };
            let members = vec![entry_of("a"), entry_of("b"), entry_of("c")];
            for entry in &members[1..] {
                let reply = pulsus_recent::members::Reply {
                    name: entry.name.clone(),
                    build: entry.build.clone(),
                    incarnation: entry.incarnation,
                    version: 0,
                    accepted: true,
                    store_from_ms: 0,
                    unheard: Vec::new(),
                    members: members.clone(),
                };
                held.observe_reply(&reply, answered);
            }
            held.tick(answered, None, true);
        });
        let state = crate::app::test_state_with_recent(&peers);
        let request = axum::http::Request::get("/ready")
            .body(axum::body::Body::empty())
            .expect("a request");
        PING_ANSWERED.with(|set| set.set(true));
        let app = crate::ops::router_for_tests(state.clone());
        let answer = app.oneshot(request).await.expect("a response");
        PING_ANSWERED.with(|set| set.set(false));
        let status = if ready { 200 } else { 503 };
        assert_eq!(answer.status(), status, "{ahead}, {age}: /ready");
        let request = axum::http::Request::get("/admin/api/v1/cluster")
            .header("authorization", "Basic YWRtaW46YWRtaW4=")
            .body(axum::body::Body::empty())
            .expect("a request");
        let app = crate::admin::router(&pulsus_config::Config::default(), None).with_state(state);
        let page = app.oneshot(request).await.expect("a response");
        let body = axum::body::to_bytes(page.into_body(), usize::MAX)
            .await
            .expect("the body");
        let shown: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
        assert_eq!(shown["members"][1]["reachable"], ready, "{ahead}, {age}");
    }
}

/// Whether every one of `nodes` is ready.
fn all_ready(nodes: &[Node]) -> bool {
    nodes
        .iter()
        .all(|node| crate::ops::membership_ready(Some(&node.peers), wall_ms()).is_ok())
}

/// No call goes between `one` and `other`, either way.
fn cut(one: &Node, other: &Node, on: bool) {
    for (from, to) in [(one, other), (other, one)] {
        if on {
            from.peers.block_outbound(&to.name);
        } else {
            from.peers.unblock_outbound(&to.name);
        }
    }
}

fn state_in(node: &Node, name: &str) -> Option<State> {
    node.peers.member(name).map(|held| held.state)
}

/// **C7**: a server of three stops for good, and another restarts before
/// the first is removed. The two are ready, remove it, and ask only each
/// other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c7_a_dead_server_is_removed_by_the_others() {
    let (mut nodes, _) = three().await;
    nodes.pop().expect("C").stop().await;
    let mut old = nodes.pop().expect("B");
    old.stop().await;
    let again = Node::start("b", &old.list, None).await;
    let learnt = || state_in(&again, "c") == Some(State::Active);
    assert!(
        within(Duration::from_secs(20), learnt).await,
        "B learns of C"
    );
    assert!(!again.accepted(), "B ready while C may be running");
    nodes.push(again);
    let without = || {
        let now = wall_ms();
        nodes.iter().all(|node| {
            let view = node.peers.view();
            let gone = node.peers.member("c");
            gone.is_some_and(|held| {
                held.state == State::Left && held.gone_ms == Some(view.floor_ms)
            }) && view.asked.len() == 1
                && view.fresh(now)
        }) && all_ready(&nodes)
    };
    assert!(
        within(Duration::from_secs(20), without).await,
        "two ready, each asking the other: {:?}",
        nodes
            .iter()
            .map(|node| node.peers.cluster(wall_ms()))
            .collect::<Vec<_>>()
    );
}

/// **C8**: a server of three that no other reaches is out of `/ready`,
/// removed, and back by itself, the same process, once reached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c8_a_cut_off_server_is_not_ready_and_comes_back() {
    let (nodes, _) = three().await;
    let (kept, lone) = (&nodes[..2], &nodes[2]);
    let process = lone.peers.own().incarnation;
    // C's `/ready` at each view of A's or B's that no longer asks C.
    let when_removed = Arc::new(Mutex::new(Vec::new()));
    for node in kept {
        let (seen, cut_off) = (Arc::clone(&when_removed), Arc::clone(&lone.peers));
        node.peers.on_view(Arc::new(move |view: &View| {
            if view.asked.iter().all(|asked| asked.name != "c") {
                let ready = crate::ops::membership_ready(Some(&cut_off), wall_ms());
                seen.lock().expect("seen").push(ready.err());
            }
        }));
    }
    for node in kept {
        cut(node, lone, true);
    }
    let body = || crate::ops::membership_ready(Some(&lone.peers), wall_ms()).err();
    let cut_off = Some("cluster: cut off, no answer from a, b".to_string());
    assert!(
        within(Duration::from_secs(10), || body() == cut_off).await,
        "{:?}",
        body()
    );
    assert!(
        within(Duration::from_secs(10), || kept
            .iter()
            .all(|node| state_in(node, "c") == Some(State::Left)))
        .await,
        "c is removed"
    );
    let seen = || when_removed.lock().expect("seen").clone();
    let both = || seen().len() >= 2;
    assert!(within(Duration::from_secs(10), both).await, "both views");
    let seen = seen();
    assert!(
        seen.iter().all(|then| *then == cut_off),
        "C out before it is removed: {seen:?}"
    );
    assert!(
        within(Duration::from_secs(10), || all_ready(kept)).await,
        "A and B ready"
    );
    for node in kept {
        cut(node, lone, false);
    }
    assert!(
        within(Duration::from_secs(10), || all_ready(&nodes)
            && lone.accepted()
            && kept.iter().all(|node| node.asks("c")))
        .await,
        "C is back: {:?}",
        body()
    );
    let own = lone.peers.own();
    assert!(own.epoch >= 3, "above its removal: {}", own.epoch);
    assert_eq!(own.incarnation, process, "the same process");
}

/// **C9**: two servers, and a split in the middle of four: nobody is
/// removed and everybody stays ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c9_no_majority_removes_nobody() {
    for names in [&["a", "b"][..], &["a", "b", "c", "d"][..]] {
        let all = list(names);
        let mut nodes = Vec::new();
        for name in names {
            nodes.push(Node::start(name, &all, None).await);
        }
        assert!(
            within(Duration::from_secs(10), || nodes.iter().all(Node::accepted)).await,
            "{names:?} accepted"
        );
        settled(&nodes).await;
        let (one, other) = nodes.split_at(names.len() / 2);
        for near in one {
            for far in other {
                cut(near, far, true);
            }
        }
        let fail_ms = Timings::for_tests().fail_ms;
        let unheard = |node: &Node| {
            node.peers
                .with_members(|held| held.unheard(wall_ms()).len())
        };
        assert!(
            within(Duration::from_secs(10), || nodes
                .iter()
                .all(|node| unheard(node) == Some(names.len() / 2)))
            .await,
            "{names:?}: silent for {fail_ms} ms"
        );
        // Each then has an answer from its own half that says so, and
        // decides.
        let all_silent = wall_ms();
        assert!(
            within(Duration::from_secs(20), || one.iter().chain(other).all(
                |node| {
                    let half = if one.iter().any(|near| near.name == node.name) {
                        one
                    } else {
                        other
                    };
                    half.iter()
                        .filter(|near| near.name != node.name)
                        .all(|near| node.peers.last_ok_ms(&near.name) > all_silent + 200)
                }
            ))
            .await,
            "{names:?}: each half still answers"
        );
        for node in &nodes {
            node.peers
                .with_members(|held| held.tick(wall_ms(), None, true));
        }
        for node in &nodes {
            for name in names {
                assert_eq!(state_in(node, name), Some(State::Active), "{names:?}");
            }
            assert!(!node.peers.view().fresh(wall_ms()), "ClickHouse answers");
        }
        assert!(
            within(Duration::from_secs(20), || all_ready(&nodes)).await,
            "{names:?} ready"
        );
    }
}

/// **C10**: two servers are cut apart, and one new server joins on each
/// side, each started with a list of only its own name, and so ready
/// before it meets anybody. Neither side removes the other's: both take
/// pushes that only they hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c10_a_server_the_silent_one_did_not_know_has_no_vote() {
    const LONG: Duration = Duration::from_secs(20);
    let all = list(&["a", "b", "c", "d"]);
    // C's and D's addresses refuse until they start: a held listener would
    // keep the calls of A and B for them.
    for (_, addr) in sub(&all, &["c", "d"]) {
        drop(take_reserved(&addr));
    }
    let mut nodes = vec![
        Node::start("a", &sub(&all, &["a", "b", "d"]), None).await,
        Node::start("b", &sub(&all, &["a", "b", "c"]), None).await,
    ];
    assert!(
        within(LONG, || nodes.iter().all(Node::accepted)).await,
        "A and B accepted"
    );
    settled(&nodes).await;
    cut(&nodes[0], &nodes[1], true);
    for node in &nodes {
        node.peers.block_outbound("c");
        node.peers.block_outbound("d");
    }
    // A and D on one side, B and C on the other.
    for (name, near, far) in [("c", 1, ["a", "d"]), ("d", 0, ["b", "c"])] {
        let joined = Node::start(name, &sub(&all, &[name]), None).await;
        assert!(
            within(LONG, || joined.accepted()).await,
            "{name} is ready alone"
        );
        for other in far {
            joined.peers.block_outbound(other);
        }
        nodes[near].peers.unblock_outbound(name);
        nodes.push(joined);
    }
    for (old, new, far) in [(0, 3, "b"), (1, 2, "a")] {
        let pair = [&nodes[old], &nodes[new]];
        let silent = || {
            pair.iter().all(|node| {
                node.peers
                    .with_members(|held| held.unheard(wall_ms()).contains(&far.to_string()))
                    == Some(true)
            })
        };
        assert!(
            within(LONG, silent).await,
            "{far} is silent: {:?}",
            pair.map(|node| node.peers.cluster(wall_ms()))
        );
        let since = wall_ms() + 200;
        let told = || {
            pair[0].peers.last_ok_ms(&pair[1].name) > since
                && pair[1].peers.last_ok_ms(&pair[0].name) > since
        };
        assert!(within(LONG, told).await, "the two tell each other");
        for node in pair {
            node.peers
                .with_members(|held| held.tick(wall_ms(), None, true));
            assert_eq!(state_in(node, far), Some(State::Active), "{far}");
            assert!(!node.peers.view().fresh(wall_ms()), "ClickHouse answers");
        }
    }
    let maps = || nodes.iter().map(|node| node.peers.cluster(wall_ms()));
    assert!(
        within(LONG, || all_ready(&nodes)).await,
        "all four ready: {:?}",
        maps().collect::<Vec<_>>()
    );
}

/// **C11**: a server joins and dies before it has answered anybody. The
/// others stay ready and keep it until an operator removes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c11_a_server_that_dies_before_its_first_answer_waits_for_an_operator() {
    const LONG: Duration = Duration::from_secs(20);
    let (nodes, all) = three().await;
    for node in &nodes {
        node.peers.block_outbound("d");
    }
    let mut joined = Node::start("d", &all, None).await;
    let listed = || nodes.iter().all(|node| node.asks("d"));
    assert!(within(LONG, listed).await, "D is in every map");
    joined.stop().await;
    for node in &nodes {
        node.peers.unblock_outbound("d");
    }
    let silent = |node: &Node| {
        node.peers
            .with_members(|held| held.unheard(wall_ms()).contains(&"d".to_string()))
            == Some(true)
    };
    assert!(
        within(LONG, || nodes.iter().all(silent)).await,
        "D is silent for all"
    );
    settled_but("d", &nodes).await;
    for node in &nodes {
        node.peers
            .with_members(|held| held.tick(wall_ms(), None, true));
        assert_eq!(state_in(node, "d"), Some(State::Active), "{}", node.name);
        assert!(!node.peers.view().fresh(wall_ms()), "ClickHouse answers");
    }
    assert!(within(LONG, || all_ready(&nodes)).await, "three ready");
    let answer = nodes[0].peers.leave(Some("d")).await;
    assert_eq!(answer.status, 202, "{:?}", answer.body);
    let whole = || {
        let fresh = |node: &Node| !node.asks("d") && node.peers.view().fresh(wall_ms());
        nodes.iter().all(fresh) && all_ready(&nodes)
    };
    assert!(within(LONG, whole).await, "memory answers again");
}

/// A running member asked to leave by an operator on another member
/// leaves gracefully: the member forwards the call, and decodes the gzipped
/// answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4b_an_operator_asks_a_running_server_to_leave() {
    let (abc, all) = three().await;
    let joined = Node::start("d", &all, None).await;
    assert!(
        within(Duration::from_secs(1), || joined.accepted()
            && abc[0].peers.last_ok_ms("d") > 0)
        .await,
        "D accepted and answering A"
    );
    let answer = abc[0].peers.leave(Some("d")).await;
    assert_eq!(answer.status, 202, "forwarded: {:?}", answer.body);
    assert_eq!(answer.body["state"], "leaving", "{:?}", answer.body);
    assert_eq!(joined.peers.own().state, State::Leaving, "D leaves");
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
            Err(failure) if attempt < 5 => eprintln!("{a_addr}: {failure}; another address"),
            Err(failure) => panic!("binds: {failure}"),
        }
    };
    let Some((single, _tasks)) = started else {
        panic!("a single server runs no membership");
    };
    assert!(
        std::net::TcpStream::connect(&a_addr).is_ok(),
        "the listener is bound"
    );
    assert!(
        within(Duration::from_millis(500), || single.view().accepted).await,
        "A accepted at its first tick: {:?}",
        single.ready_reason(wall_ms())
    );
    let ad = vec![
        ("a".to_string(), a_addr.clone()),
        ("d".to_string(), free_addr()),
    ];
    let joined = Node::start("d", &ad, None).await;
    assert!(
        within(Duration::from_secs(1), || joined.accepted()
            && single.view().accepted)
        .await,
        "both accepted: D {:?}",
        joined.peers.ready_reason(wall_ms())
    );
    assert!(
        within(Duration::from_secs(3), || single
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
    let now_ms = wall_ms();
    let peers = |me: &str, names: &[&str]| {
        let list = names
            .iter()
            .map(|n| (n.to_string(), "127.0.0.1:1".to_string()))
            .collect();
        let mut cfg = PeerConfig::new(me, list, None, "test");
        cfg.timings = Timings::for_tests();
        Peers::new(cfg)
    };
    let row = |node_peers: &Peers| membership_ready(Some(node_peers), now_ms).err();
    // Row 4: left.
    let left = peers("a", &["a"]);
    left.with_members(|held: &mut Members| {
        held.begin_leave(now_ms - 2_000).expect("begins");
        held.tick(now_ms - 1_000, None, true);
    })
    .expect("seam");
    assert_eq!(row(&left).as_deref(), Some("cluster: left"), "row 4");
    // Row 5: leaving.
    let leaving = peers("a", &["a"]);
    leaving
        .with_members(|m: &mut Members| m.begin_leave(now_ms).expect("begins"))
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
        .with_members(|held: &mut Members| {
            let mut other = held.own().clone();
            other.name = "b".to_string();
            other.addr = "127.0.0.1:2".to_string();
            other.incarnation = 99;
            Members::merge(held, &[other], now_ms);
            held.tick(now_ms, None, true);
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
        .with_members(|m: &mut Members| m.tick(now_ms, None, true))
        .expect("seam");
    assert_eq!(row(&fresh), None, "accepted");
    assert_eq!(membership_ready(None, now_ms), Ok(()), "membership off");
    // The order: the ping and the label cache come first.
    let answer = readiness_with(async { Ok(()) }, None, Some(&leaving)).await;
    assert_eq!(
        answer,
        Err("cluster: leaving".to_string()),
        "readiness_with"
    );
    let answer = readiness_with(
        async { Err(pulsus_clickhouse::ChError::Connect("refused".to_string())) },
        None,
        Some(&leaving),
    )
    .await;
    assert!(
        answer
            .expect_err("unready")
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
    let node_a = Node::start("a", &[b_at.clone(), a_at.clone()], None).await;
    let node_b = Node::start("b", &[a_at, b_at], None).await;
    let settled = within(Duration::from_secs(3), || {
        let now = wall_ms();
        node_a.accepted()
            && node_b.accepted()
            && label_source_of(&node_b, now).as_deref() == Some("a")
            && label_source_of(&node_a, now).is_none()
    })
    .await;
    let now = wall_ms();
    assert!(
        settled,
        "A's source {:?}, B's source {:?}",
        label_source_of(&node_a, now),
        label_source_of(&node_b, now)
    );
}

/// **P3 (issue #946, addendum 3).** C lists only B and joins through it;
/// once accepted, its source is A, which no list of C's names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_in_no_list_follows_by_name() {
    let all = list(&["a", "b", "c"]);
    let ab = sub(&all, &["a", "b"]);
    let node_a = Node::start("a", &ab, None).await;
    let node_b = Node::start("b", &ab, None).await;
    assert!(
        within(Duration::from_secs(3), || node_a.accepted()
            && node_b.accepted())
        .await,
        "A and B accepted"
    );
    let node_c = Node::start("c", &sub(&all, &["b", "c"]), None).await;
    let settled = within(Duration::from_secs(3), || {
        let now = wall_ms();
        node_c.accepted()
            && label_source_of(&node_c, now).as_deref() == Some("a")
            && label_source_of(&node_a, now).is_none()
    })
    .await;
    let now = wall_ms();
    assert!(
        settled,
        "C accepted {}, C's source {:?}, A's source {:?}",
        node_c.accepted(),
        label_source_of(&node_c, now),
        label_source_of(&node_a, now)
    );
}
