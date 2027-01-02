//! Issue #990: a read request that would take the process past its memory
//! limit is ended with an error, so the process is not killed.
//!
//! The process's own memory is measured, never summed from counts. The
//! counts of `request_memory` only say which request to end.

use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::middleware::{self, DeadlineClass};
use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::{Next, from_fn};
use axum::response::{IntoResponse, Response};
use http_body::{Frame, SizeHint};
use pulsus_clickhouse::request_memory::{self, LettingGo, Look, Name, RequestMemory, Requests};
use pulsus_meter::Metered;

const MIB: u64 = 1 << 20;
/// The room kept free is never more than this, however large the limit.
const MOST_ROOM: u64 = 2048 * MIB;
/// The fastest the process is taken to grow, for how long to sleep.
const GROWTH_PER_MS: u64 = 4 * MIB;
const LONGEST_SLEEP: Duration = Duration::from_millis(100);
const SHORTEST_SLEEP: Duration = Duration::from_millis(5);
/// How long an ended request has to let go before another is ended, below
/// the last mark; and the most above it, where [`Marks::wait`] says less.
const RELEASE: Duration = request_memory::LATE;
const RELEASE_LATE: Duration = Duration::from_millis(50);
/// How often the allocator is told to give memory back.
const TRIM_EVERY: Duration = Duration::from_secs(1);

static LIMIT: OnceLock<u64> = OnceLock::new();

fn requests() -> &'static Requests {
    static REQUESTS: OnceLock<Requests> = OnceLock::new();
    REQUESTS.get_or_init(Requests::default)
}

/// TEST SEAM: tells the running requests of `path` to stop; how many.
#[cfg(test)]
pub(crate) fn stop_running(path: &str) -> usize {
    let running = requests().look(Instant::now()).running;
    let of_path = running.iter().filter(|one| one.name().path == path);
    of_path.filter(|one| one.stop()).count()
}

/// Where requests start to be ended, from the process's limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Marks {
    /// Past it one line names the largest requests; they are served.
    warn: u64,
    /// Past it the largest request is ended, if it holds more than a share.
    mark: u64,
    /// Past it the largest request is ended whatever it holds.
    last: u64,
    limit: u64,
}

impl Marks {
    fn of(limit: u64) -> Self {
        let room = (limit / 4).min(MOST_ROOM);
        Marks {
            warn: limit - 2 * room,
            mark: limit - room,
            last: limit - room / 2,
            limit,
        }
    }

    /// How long to wait for a request that lets go, at `used` bytes. Above
    /// the last mark no longer than what is left lasts at the fastest growth.
    fn wait(&self, used: u64) -> Duration {
        if used <= self.last {
            return RELEASE;
        }
        let left = self.limit.saturating_sub(used) / GROWTH_PER_MS;
        RELEASE_LATE.min(Duration::from_millis(left))
    }

    /// One running request's part of the room between the marks.
    fn share(&self, running: usize) -> u64 {
        (self.last - self.mark) / running.max(1) as u64
    }
}

/// Where one version of the control groups tells a group's limit.
struct Version {
    /// The controllers in the process's own line of `/proc/self/cgroup`.
    controller: &'static str,
    /// The kind of its mount, and the option that names the controller.
    kind: &'static str,
    option: &'static str,
    file: &'static str,
}

/// Version 1 mounts each controller apart, and tells a group without a limit
/// by a number larger than any machine.
const VERSIONS: [Version; 2] = [
    Version {
        controller: "",
        kind: "cgroup2",
        option: "",
        file: "memory.max",
    },
    Version {
        controller: "memory",
        kind: "cgroup",
        option: "memory",
        file: "memory.limit_in_bytes",
    },
];

/// The process's limit, where no setting gives it: the smallest of its
/// control group's, the groups' above it, and the machine's memory.
fn found_limit(read: impl Fn(&Path) -> Option<String>) -> Option<u64> {
    let group = |version: &Version| {
        let membership = read(Path::new("/proc/self/cgroup"))?;
        let mounts = read(Path::new("/proc/self/mountinfo"))?;
        let (mount, group) = group_path(version, &membership, &mounts)?;
        group
            .ancestors()
            .take_while(|at| at.starts_with(&mount))
            .filter_map(|at| read(&at.join(version.file))?.trim().parse().ok())
            .min()
    };
    let machine = || {
        let info = read(Path::new("/proc/meminfo"))?;
        let total = info
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))?;
        let kib: u64 = total.split_whitespace().next()?.parse().ok()?;
        Some(kib * 1024)
    };
    VERSIONS.iter().filter_map(group).chain(machine()).min()
}

/// Where `version`'s control groups are mounted, and the process's group
/// there. A mount may show only part of the tree: the group is found from
/// the part's root, and one outside it is taken to be the mount itself.
fn group_path(version: &Version, membership: &str, mounts: &str) -> Option<(PathBuf, PathBuf)> {
    let own = membership.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':').skip(1);
        let controllers = fields.next()?;
        let own = fields.next()?;
        let named = controllers.split(',').any(|one| one == version.controller);
        named.then_some(own)
    })?;
    let (root, mount) = mounts.lines().find_map(|line| {
        let (fields, kind) = line.split_once(" - ")?;
        let mut fields = fields.split(' ').skip(3);
        let found = (fields.next()?, fields.next()?);
        let mut kind = kind.split(' ');
        let own_kind = kind.next() == Some(version.kind);
        let option = |options: &str| options.split(',').any(|one| one == version.option);
        let named = version.option.is_empty() || kind.nth(1).is_some_and(option);
        (own_kind && named).then_some(found)
    })?;
    let below = Path::new(own)
        .strip_prefix(root)
        .ok()
        .filter(|below| !below.components().any(|part| part == Component::ParentDir));
    let mount = PathBuf::from(mount);
    let group = below.map_or_else(|| mount.clone(), |below| mount.join(below));
    Some((mount, group))
}

/// Starts the check, on a thread of its own: the request threads may all be
/// busy when it is needed. `set` is the resolved setting.
pub(crate) fn start(set: Option<u64>) {
    let found = || found_limit(|path| std::fs::read_to_string(path).ok());
    let Some(limit) = set.or_else(found) else {
        tracing::warn!("no memory limit found: set PULSUS_MEMORY_LIMIT_BYTES");
        return;
    };
    let _ = LIMIT.set(limit);
    let marks = Marks::of(limit);
    request_memory::set_last(marks.last);
    tracing::info!(limit, mark = marks.mark, last = marks.last, "memory limit");
    std::thread::spawn(move || {
        let mut check = Check::new(marks);
        loop {
            let trim = || {
                // SAFETY: `malloc_trim` may be called at any time from any thread.
                unsafe { libc::malloc_trim(0) };
            };
            let checked = check.once(Instant::now(), request_memory::used, trim, requests());
            checked.tell(limit);
            std::thread::sleep(checked.sleep);
        }
    });
}

/// The check: what it did last.
struct Check {
    marks: Marks,
    trimmed: Option<Instant>,
    /// A request has let go since the last trim.
    let_go: bool,
    /// Memory could not be read, and that was told.
    unread: bool,
    /// Memory has not been below the first mark since the last warning.
    warned: bool,
    /// Since when nobody was ended because one is letting go.
    waiting_from: Option<Instant>,
}

/// What one check has to say, and how long to sleep after it.
#[derive(Debug, Default, PartialEq)]
struct Checked {
    sleep: Duration,
    /// None when memory could not be read.
    used: Option<u64>,
    /// That it could not, once until it can.
    unread: bool,
    /// Past the first mark: the three largest running, once.
    warn: Option<Vec<Named>>,
    stopped: Option<Named>,
    late: Vec<Name>,
}

/// A request and the bytes counted for it.
#[derive(Debug, Clone, PartialEq)]
struct Named {
    name: Name,
    bytes: u64,
}

impl Named {
    fn of(request: &RequestMemory) -> Self {
        Named {
            name: request.name().clone(),
            bytes: request.held(),
        }
    }
}

/// One request was told to stop: by the check, or by itself because what it
/// needs next does not fit.
fn tell_stopped(query: &Named, why: &str) {
    let Name { path, request_id } = &query.name;
    let bytes = query.bytes;
    tracing::warn!(
        path,
        request_id,
        bytes,
        why,
        "query stopped: short of memory"
    );
    metrics::counter!("pulsus_memory_stopped_requests_total").increment(1);
}

const HELD_THE_MOST: &str = "held the most";
const NEEDS_MORE: &str = "needs more than is left";

impl Checked {
    /// Writes the lines and the metrics, the limit each time: it may be told
    /// before the metrics are collected.
    fn tell(&self, limit: u64) {
        metrics::gauge!("pulsus_memory_limit_bytes").set(limit as f64);
        if let Some(used) = self.used {
            metrics::gauge!("pulsus_memory_used_bytes").set(used as f64);
        }
        let (off, most_off) = pulsus_meter::off();
        metrics::counter!("pulsus_memory_miscounted_requests_total").absolute(off);
        metrics::gauge!("pulsus_memory_most_miscounted_bytes").set(most_off as f64);
        if self.unread {
            tracing::warn!("memory used cannot be read: no query is stopped for it");
        }
        if let Some(largest) = &self.warn {
            let (used, last) = (self.used, Marks::of(limit).last);
            tracing::warn!(used, last, ?largest, "memory is running short");
        }
        if let Some(query) = &self.stopped {
            tell_stopped(query, HELD_THE_MOST);
        }
        for Name { path, request_id } in &self.late {
            tracing::warn!(path, request_id, "a stopped query still holds its memory");
        }
    }
}

impl Check {
    fn new(marks: Marks) -> Self {
        Check {
            marks,
            trimmed: None,
            let_go: false,
            unread: false,
            warned: false,
            waiting_from: None,
        }
    }

    /// One check at `now`: ends at most one request.
    fn once(
        &mut self,
        now: Instant,
        mut used: impl FnMut() -> Option<u64>,
        mut trim: impl FnMut(),
        requests: &Requests,
    ) -> Checked {
        let mut look = requests.look(now);
        self.let_go |= look.let_go;
        let Some(mut bytes) = used() else {
            return self.not_read(look);
        };
        let (mut chosen, mut waiting) = self.largest(now, bytes, &look);
        // Memory freed by others stays with the process until it is given
        // back: nobody is ended before that was done and memory read again.
        // Once more where one let go meanwhile: what it freed may be missed.
        let since_trim = self.trimmed.map(|at| now.duration_since(at));
        let mut due = since_trim.is_none_or(|since| since >= TRIM_EVERY);
        for _ in 0..2 {
            let wanted = std::mem::take(&mut due) || (self.let_go && chosen.is_some());
            if bytes <= self.marks.mark || !wanted {
                break;
            }
            trim();
            self.trimmed = Some(now);
            self.let_go = false;
            let Some(after) = used() else {
                return self.not_read(look);
            };
            bytes = after;
            // Requests have come and gone meanwhile. A look keeps those it
            // found alive, so the first is let go before the second.
            let late = std::mem::take(&mut look).late;
            look = requests.look(now);
            look.late.extend(late);
            self.let_go |= look.let_go;
            (chosen, waiting) = self.largest(now, bytes, &look);
        }
        // From the reading that decides, not from one before memory was
        // given back: the wait would start again.
        self.waiting_from = waiting.filter(|_| chosen.is_none());
        // One that has just stopped itself tells that itself.
        let ended = chosen.filter(|largest| largest.stop());
        let stopped = ended.map(Named::of);
        self.unread = false;
        let past = bytes > self.marks.warn;
        let warn = (past && !self.warned).then(|| {
            let mut largest: Vec<Named> = look.running.iter().map(|one| Named::of(one)).collect();
            largest.sort_by_key(|one| std::cmp::Reverse(one.bytes));
            largest.truncate(3);
            largest
        });
        self.warned = past;
        let away = self.marks.mark.saturating_sub(bytes) / GROWTH_PER_MS;
        Checked {
            sleep: Duration::from_millis(away).clamp(SHORTEST_SLEEP, LONGEST_SLEEP),
            used: Some(bytes),
            unread: false,
            warn,
            stopped,
            late: look.late,
        }
    }

    /// Either reading failed. Memory that cannot be read is no memory used
    /// and no memory short: nobody is ended, and it is asked for again soon.
    fn not_read(&mut self, look: Look) -> Checked {
        Checked {
            sleep: SHORTEST_SLEEP,
            unread: !std::mem::replace(&mut self.unread, true),
            late: look.late,
            ..Checked::default()
        }
    }

    /// The request to end at `bytes` used, if any: the largest running one,
    /// unless those letting go are waited for. The wait is one for all of
    /// them: a next one does not make it longer. Also since when they are
    /// waited for, if they are; nothing is changed here.
    fn largest<'look>(
        &self,
        now: Instant,
        bytes: u64,
        look: &'look Look,
    ) -> (Option<&'look RequestMemory>, Option<Instant>) {
        let too_much = bytes.saturating_sub(self.marks.mark);
        if too_much == 0 {
            return (None, None);
        }
        let wait = self.marks.wait(bytes);
        let in_time = |one: &&LettingGo| now.duration_since(one.since) < wait;
        let letting_go: Vec<_> = look.letting_go.iter().filter(in_time).collect();
        let enough = letting_go.iter().map(|one| one.held).sum::<u64>() >= too_much;
        let waits = enough || letting_go.iter().any(|one| one.stopped);
        let waiting_from = waits.then(|| self.waiting_from.unwrap_or(now));
        let waiting = waiting_from.is_some_and(|from| now.duration_since(from) < wait);
        let share = self.marks.share(look.running.len());
        let largest = look.running.iter().max_by_key(|request| request.held());
        let large = |one: &&Arc<RequestMemory>| bytes > self.marks.last || one.held() > share;
        let chosen = largest.filter(large).filter(|_| !waiting);
        (chosen.map(|one| &**one), waiting_from)
    }
}

/// `reads` with every route behind [`stoppable`]. Routes that store
/// something are not passed here.
pub(crate) fn guard<S: Clone + Send + Sync + 'static>(reads: Router<S>) -> Router<S> {
    reads.route_layer(from_fn(stoppable))
}

/// An answer's body: its work and what it holds are still the request's.
struct Kept(Metered<Body>);

impl HttpBody for Kept {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        // The connection's task frees each frame when it is sent.
        self.0.with(|body| {
            let frame = body.poll_frame(context);
            frame.map_ok(|frame| frame.map_data(pulsus_meter::lent))
        })
    }

    fn is_end_stream(&self) -> bool {
        self.0.get().is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.0.get().size_hint()
    }
}

/// On the answer of a guarded route, for the test of which are.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct Guarded;

/// Runs a read request where the check can end it: the same way the request
/// deadline does, by dropping the work and answering an error.
async fn stoppable(req: Request, next: Next) -> Response {
    // It is not served and holds little: it is not counted, and never ended.
    if middleware::explain_mode(req.headers()) == middleware::ExplainMode::Only {
        return next.run(req).await;
    }
    let path = req.uri().path().to_string();
    // The id finds the query's text in the slow query log.
    let request = requests().enter(&path, &crate::request_id::current_or_new());
    let work = request_memory::scope(request.clone(), next.run(req));
    let response = tokio::select! {
        biased;
        () = request.stopped() => None,
        response = work => Some(response),
    };
    // An error of a stopped request, whatever it says, is of the stop's
    // making or hides it; an answer that is ready is given.
    let failed = |status: StatusCode| status.is_client_error() || status.is_server_error();
    let response = match response {
        Some(response) if !(request.is_stopped() && failed(response.status())) => {
            response.map(|body| Body::new(Kept(Metered::new(request.handle(), body))))
        }
        _ if request.needs_more() => {
            tell_stopped(&Named::of(&request), NEEDS_MORE);
            refusal(&path, NEEDS_MORE)
        }
        _ => refusal(&path, HELD_THE_MOST),
    };
    #[cfg(test)]
    let response = (axum::Extension(Guarded), response).into_response();
    response
}

fn refusal(path: &str, why: &str) -> Response {
    let message = format!(
        "query stopped: the server is short of memory (limit {} bytes, PULSUS_MEMORY_LIMIT_BYTES) and this query {why}; select fewer series or a shorter range",
        LIMIT.get().copied().unwrap_or(0)
    );
    match middleware::deadline_class(path) {
        DeadlineClass::PromApiEnvelope => crate::prom_api::memory_response(message),
        DeadlineClass::Connect => crate::profiles_api::connect::memory_response(&message),
        DeadlineClass::ProfilesHttp => crate::profiles_api::connect::http_memory_response(&message),
        // No push is behind this layer, and no gRPC route is a read.
        DeadlineClass::Grpc | DeadlineClass::Push | DeadlineClass::Bare => {
            crate::logs_api::error::memory_response(path, &message)
                .unwrap_or_else(|| (StatusCode::UNPROCESSABLE_ENTITY, message).into_response())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::routing::get;
    use tower::ServiceExt;

    const GIB: u64 = 1024 * MIB;

    #[test]
    fn the_marks_fit_a_small_and_a_large_server() {
        let of = |limit| {
            let marks = Marks::of(limit);
            [marks.warn, marks.mark, marks.last].map(|mark| mark / MIB)
        };
        assert_eq!(of(2304 * MIB), [1152, 1728, 2016]);
        assert_eq!(of(2 * GIB), [1024, 1536, 1792]);
        assert_eq!(of(64 * GIB), [60, 62, 63].map(|gib| gib * 1024));
    }

    /// The nearer memory is to the mark, the sooner the next look.
    #[test]
    fn the_check_sleeps_less_the_nearer_the_mark() {
        let marks = Marks::of(2 * GIB);
        let sleep = |below: u64| {
            let used = || Some(marks.mark - below * MIB);
            let requests = Requests::default();
            let checked = Check::new(marks).once(Instant::now(), used, || {}, &requests);
            checked.sleep.as_millis()
        };
        assert_eq!([0, 80, 400, 1_000].map(sleep), [5, 20, 100, 100]);
        let past = || Some(marks.last);
        let requests = Requests::default();
        let checked = Check::new(marks).once(Instant::now(), past, || {}, &requests);
        assert_eq!(checked.sleep, SHORTEST_SLEEP);
    }

    /// A check over requests holding `held` MiB, at 2,304 MiB: mark 1,728,
    /// last 2,016, so a share of 288 MiB between those running.
    struct Rig {
        requests: Requests,
        all: Vec<Option<Arc<RequestMemory>>>,
        check: Check,
        start: Instant,
    }

    impl Rig {
        fn new(held: &[u64]) -> Self {
            let requests = Requests::default();
            let all = held.iter().enumerate().map(|(at, held)| {
                let request = requests.enter(&format!("/{at}"), "id");
                request.handle().add((held * MIB) as i64);
                Some(request)
            });
            Rig {
                all: all.collect(),
                requests,
                check: Check::new(Marks::of(2304 * MIB)),
                start: Instant::now(),
            }
        }

        /// The requests stopped after a check `ms` in, at `used` MiB.
        fn at(&mut self, ms: u64, used: u64) -> Vec<usize> {
            let now = self.start + Duration::from_millis(ms);
            let used = || Some(used * MIB);
            self.check.once(now, used, || (), &self.requests);
            let stopped = |one: &Option<Arc<RequestMemory>>| {
                one.as_ref().is_some_and(|request| request.is_stopped())
            };
            (0..self.all.len())
                .filter(|&at| stopped(&self.all[at]))
                .collect()
        }
    }

    #[test]
    fn the_largest_is_ended_and_the_small_are_left() {
        assert_eq!(Rig::new(&[900, 5]).at(0, 1728), [0; 0], "at the mark");
        assert_eq!(Rig::new(&[5, 900, 700]).at(0, 1729), [1], "past it");
        assert_eq!(Rig::new(&[60, 72, 5, 5]).at(0, 1729), [0; 0], "at a share");
        assert_eq!(Rig::new(&[60, 73, 5, 5]).at(0, 1729), [1]);
        assert_eq!(Rig::new(&[60, 72, 5, 5]).at(0, 2017), [1], "past the last");
        assert_eq!(Rig::new(&[]).at(0, 2300), [0; 0]);
    }

    /// The first is stopped and its handler does not return: it is neither
    /// chosen again nor counted among those running.
    #[test]
    fn a_stopped_request_is_not_chosen_again() {
        let mut rig = Rig::new(&[900, 150, 5]);
        assert_eq!(rig.at(0, 1800), [0]);
        // The next check sees it letting go, and gives it 500 ms from there.
        assert_eq!(rig.at(5, 1800), [0]);
        assert_eq!(rig.at(504, 1800), [0]);
        // A share is 144 MiB by the two that run, 96 by all three.
        assert_eq!(rig.at(505, 1800), [0, 1]);
        let mut rig = Rig::new(&[900, 140, 5]);
        assert_eq!(rig.at(0, 1800), [0]);
        assert_eq!(rig.at(5, 1800), [0]);
        assert_eq!(rig.at(505, 1800), [0], "under a share of 144");
        assert_eq!(rig.at(506, 2017), [0, 1], "past the last mark");
        let mut rig = Rig::new(&[900, 800]);
        assert_eq!(rig.at(0, 2017), [0]);
        assert_eq!(rig.at(5, 2017), [0]);
        assert_eq!(rig.at(54, 2017), [0]);
        assert_eq!(rig.at(55, 2017), [0, 1], "50 ms past the last mark");
    }

    /// A request whose worker outlives its handler is waited for, stopped or
    /// not, if it is large.
    #[test]
    fn one_is_ended_at_a_time_while_it_lets_go() {
        for stopped in [true, false] {
            let mut rig = Rig::new(&[900, 800]);
            let worker = rig.all[0].as_ref().map(|request| request.handle());
            if stopped {
                assert_eq!(rig.at(0, 1800), [0]);
            }
            rig.all[0] = None;
            assert_eq!(rig.at(100, 1800), [0; 0], "the worker still holds it");
            drop(worker);
            assert_eq!(rig.at(200, 1800), [1], "it has let go");
        }
        // One that was stopped is waited for though 200 MiB are too much.
        let mut rig = Rig::new(&[170, 160, 5]);
        assert_eq!(rig.at(0, 1928), [0]);
        assert_eq!(rig.at(5, 1928), [0]);
        let mut rig = Rig::new(&[71, 800]);
        let _worker = rig.all[0].as_ref().map(|request| request.handle());
        rig.all[0] = None;
        assert_eq!(rig.at(0, 1800), [1], "72 MiB too much: 71 do not help");
    }

    /// At 512 MiB: a mark of 384 and 420 used, so 36 too much. An answer of 48
    /// is being sent, then it and a small reader finish. The panel that is
    /// left runs on, whether or not a check saw the answer being sent.
    #[test]
    fn one_that_is_enough_is_waited_for_whoever_else_finishes() {
        for seen in [true, false] {
            let mut rig = Rig::new(&[48, 100, 5]);
            rig.check = Check::new(Marks::of(512 * MIB));
            let requests = &rig.requests;
            let steady = || Some(300 * MIB);
            rig.check.once(rig.start, steady, || (), requests);
            rig.check.trimmed = Some(rig.start);
            let body = rig.all[0].take().map(|request| request.handle());
            if seen {
                assert_eq!(rig.at(5, 420), [0; 0], "it is being sent");
                rig.all[2] = None;
                assert_eq!(rig.at(10, 420), [0; 0], "one is left running");
            }
            rig.all[2] = None;
            drop(body);
            let trimmed = Cell::new(false);
            let used = || Some(if trimmed.get() { 372 } else { 420 } * MIB);
            let now = rig.start + Duration::from_millis(15);
            let trim = || trimmed.set(true);
            let checked = rig.check.once(now, used, trim, &rig.requests);
            assert!(checked.stopped.is_none() && trimmed.get(), "{seen}");
        }
    }

    /// Those letting go are weighed together: two of 20 MiB are enough for
    /// the 36 that are too much, two of 17 are not.
    #[test]
    fn those_letting_go_are_weighed_together() {
        for (body, ended) in [(20, vec![]), (17, vec![2])] {
            let mut rig = Rig::new(&[body, body, 100]);
            rig.check = Check::new(Marks::of(512 * MIB));
            let _sent = [0, 1].map(|at| rig.all[at].take().map(|one| one.handle()));
            assert_eq!(rig.at(0, 420), ended, "two of {body}");
        }
    }

    /// Large answers sent one after another, each within its own wait, do
    /// not keep the largest query running past one wait. The one that is
    /// ended then has its own.
    #[test]
    fn a_next_one_letting_go_makes_the_wait_no_longer() {
        let mut rig = Rig::new(&[900, 400, 400, 400, 800]);
        let handles: Vec<_> = rig
            .all
            .iter()
            .flatten()
            .map(|request| request.handle())
            .collect();
        for (ms, finished) in [(0, 1), (300, 2), (490, 3)] {
            rig.all[finished] = None;
            assert_eq!(rig.at(ms, 1800), [0; 0], "at {ms} ms");
        }
        assert_eq!(rig.at(510, 1800), [0]);
        assert_eq!(rig.at(515, 1800), [0]);
        assert_eq!(rig.at(1_000, 1800), [0]);
        assert_eq!(rig.at(1_020, 1800), [0, 4]);
        drop(handles);

        // Nor does a first reading at which the one still being sent would
        // not do, when it does once the memory of the other is given back.
        let mut rig = Rig::new(&[900, 64, 64]);
        let mut sent: Vec<_> = rig.all[1..]
            .iter()
            .flatten()
            .map(|request| request.handle())
            .collect();
        for (ms, finished) in [(0, 1), (300, 2)] {
            rig.all[finished] = None;
            assert_eq!(rig.at(ms, 1790), [0; 0], "at {ms} ms");
        }
        sent.remove(0);
        let mut readings = [1850, 1790].into_iter();
        let used = || readings.next().map(|used: u64| used * MIB);
        let now = rig.start + Duration::from_millis(490);
        let checked = rig.check.once(now, used, || {}, &rig.requests);
        assert_eq!((checked.used, checked.stopped), (Some(1790 * MIB), None));
        assert_eq!(rig.at(499, 1790), [0; 0]);
        assert_eq!(rig.at(510, 1790), [0]);
    }

    /// The stopped query lets go while memory is given back, too late for it:
    /// what it freed still counts as used, and a small query has just come.
    #[test]
    fn one_that_lets_go_while_memory_is_given_back_ends_nobody_else() {
        let mut rig = Rig::new(&[900, 5]);
        rig.all[0].as_ref().unwrap().stop();
        let mut goes = rig.all[0].take();
        let trims = Cell::new(0);
        let used = || Some(if trims.get() < 2 { 2100 } else { 300 } * MIB);
        let trim = || {
            trims.set(trims.get() + 1);
            drop(goes.take());
        };
        let checked = rig.check.once(rig.start, used, trim, &rig.requests);
        assert_eq!(checked.stopped, None, "{} trims", trims.get());
    }

    /// Small ones that finish while memory is given back do not hold off the
    /// end of the largest: it is given back twice, and no more.
    #[test]
    fn those_that_keep_finishing_do_not_save_the_largest() {
        let mut rig = Rig::new(&[900, 5, 5, 5, 5]);
        let mut small: Vec<_> = rig.all[1..].iter_mut().map(Option::take).collect();
        let trims = Cell::new(0);
        let trim = || {
            trims.set(trims.get() + 1);
            small.pop();
        };
        let checked = rig
            .check
            .once(rig.start, || Some(2100 * MIB), trim, &rig.requests);
        assert_eq!(trims.get(), 2);
        assert_eq!(checked.stopped.expect("one is ended").name.path, "/0");
    }

    /// Giving memory back takes a while: who came meanwhile is looked at
    /// too, and what the first look found is not lost.
    #[test]
    fn the_requests_are_looked_at_again_after_memory_is_given_back() {
        let mut rig = Rig::new(&[80, 5, 5]);
        rig.all[1].as_ref().unwrap().stop();
        rig.requests.look(rig.start - request_memory::LATE);
        let mut goes = rig.all[2].take();
        let mut came = None;
        let trim = || {
            if goes.take().is_some() {
                let request = rig.requests.enter("/came", "id");
                request.handle().add((900 * MIB) as i64);
                came = Some(request);
            }
        };
        let used = || Some(1800 * MIB);
        let checked = rig.check.once(rig.start, used, trim, &rig.requests);
        let stopped = checked.stopped.expect("one is ended");
        assert_eq!(stopped.name.path, "/came");
        assert!(came.is_some_and(|request| request.is_stopped()));
        let late = checked.late.iter().map(|name| &name.path);
        assert_eq!(late.collect::<Vec<_>>(), ["/1"], "seen by the first look");
        assert!(!rig.check.let_go, "what /2 freed is given back too");
    }

    /// One that stopped itself just before the check would is told once, by
    /// itself.
    #[test]
    fn a_request_that_stopped_itself_is_not_told_twice() {
        let mut rig = Rig::new(&[900, 5]);
        rig.check.trimmed = Some(rig.start);
        let used = || {
            rig.all[0].as_ref().unwrap().stop();
            Some(1800 * MIB)
        };
        let checked = rig.check.once(rig.start, used, || (), &rig.requests);
        assert_eq!(checked.stopped, None);
    }

    #[test]
    fn freed_memory_is_given_back_before_another_is_ended() {
        let mut rig = Rig::new(&[900, 800]);
        let start = rig.start;
        let trimmed = Cell::new(0);
        let once = |ms, before: u64, after: u64, rig: &mut Rig| {
            let had = trimmed.get();
            let used = || Some(if trimmed.get() > had { after } else { before } * MIB);
            let trim = || trimmed.set(had + 1);
            let now = start + Duration::from_millis(ms);
            rig.check.once(now, used, trim, &rig.requests);
            trimmed.get() - had
        };
        let is_stopped = |rig: &Rig, at: usize| {
            rig.all[at]
                .as_ref()
                .is_some_and(|request| request.is_stopped())
        };
        // Freed by earlier requests: nobody is ended.
        assert_eq!(once(0, 1800, 900, &mut rig), 1);
        assert!(!is_stopped(&rig, 0));
        // At most once a second.
        assert_eq!(once(500, 1800, 900, &mut rig), 0);
        assert!(is_stopped(&rig, 0));
        // The stopped one lets go while memory is below the mark; past it
        // again, that is given back at once and the second runs on.
        rig.all[0] = None;
        assert_eq!(once(510, 1700, 1700, &mut rig), 0);
        assert_eq!(once(520, 1800, 900, &mut rig), 1);
        assert!(!is_stopped(&rig, 1));
        assert_eq!(once(1519, 1800, 900, &mut rig), 0);
        assert!(is_stopped(&rig, 1));
        assert_eq!(once(1520, 1800, 900, &mut rig), 1);
        // One that nobody stopped finishes just after a trim: the next panel
        // is not ended for what it held. With nobody to end, nothing is
        // given back before the second is over.
        let mut rig = Rig::new(&[400, 300, 5]);
        assert_eq!(once(0, 1800, 1800, &mut rig), 1);
        assert!(is_stopped(&rig, 0));
        let mut rig = Rig::new(&[90, 80, 5]);
        assert_eq!(once(0, 1800, 1800, &mut rig), 1);
        rig.all[2] = None;
        assert_eq!(once(5, 1800, 900, &mut rig), 0);
        let body = rig.all[0].as_ref().map(|request| request.handle());
        rig.all[1].as_ref().unwrap().handle().add(300 << 20);
        rig.all[0].as_ref().unwrap().handle().add(500 << 20);
        rig.all[0] = None;
        assert_eq!(once(10, 1800, 900, &mut rig), 0, "its answer is sent");
        assert!(!is_stopped(&rig, 1));
        drop(body);
        assert_eq!(once(15, 1800, 900, &mut rig), 1, "it has let go");
        assert!(!is_stopped(&rig, 1));
        assert_eq!(once(20, 1800, 900, &mut rig), 0);
        assert!(is_stopped(&rig, 1), "nothing was given back");
    }

    /// The smallest server the documents name, 512 MiB: the last mark leaves
    /// 64 MiB. Memory rises 2 MiB a millisecond and nobody lets go: when each
    /// is told to stop.
    #[test]
    fn the_wait_ends_before_the_room_does() {
        let marks = Marks::of(512 * MIB);
        assert_eq!([marks.mark, marks.last].map(|mark| mark / MIB), [384, 448]);
        let wait = |used: u64| marks.wait(used * MIB).as_millis();
        assert_eq!([448, 449, 480, 512, 600].map(wait), [500, 15, 8, 0, 0]);
        let large = Marks::of(64 * GIB);
        assert_eq!(large.wait(large.last + 1).as_millis(), 50);
        let mut rig = Rig::new(&[120, 110, 100, 90]);
        rig.check = Check::new(marks);
        let mut stopped_at = Vec::new();
        for ms in (0..60).step_by(5) {
            let used = 449 + 2 * ms;
            for at in rig.at(ms, used) {
                if !stopped_at.iter().any(|(one, _)| *one == at) {
                    stopped_at.push((at, used));
                }
            }
        }
        assert_eq!(stopped_at, [(0, 449), (1, 479), (2, 499), (3, 509)]);
    }

    /// Memory that cannot be read is not zero: nobody is ended and nothing
    /// is told of it but once that it cannot; then the check goes on.
    #[test]
    fn memory_that_cannot_be_read_ends_nobody_until_it_can() {
        let mut rig = Rig::new(&[900, 5]);
        let mut once = |used: Option<u64>| {
            let used = || used.map(|used| used * MIB);
            rig.check.once(rig.start, used, || (), &rig.requests)
        };
        let known = once(Some(1000));
        assert_eq!((known.used, known.unread), (Some(1000 * MIB), false));
        for told in [true, false] {
            let checked = once(None);
            assert_eq!((checked.used, checked.unread), (None, told));
            assert_eq!(checked.sleep, SHORTEST_SLEEP);
            assert!(checked.stopped.is_none() && checked.warn.is_none());
        }
        assert!(once(Some(1800)).stopped.is_some());
        assert!(once(None).unread, "told again");
        // Read, given back, and then not read: the first reading is old.
        let mut rig = Rig::new(&[900, 5]);
        for told in [true, false] {
            let mut readings = [Some(1800 * MIB), None].into_iter();
            let used = || readings.next().expect("two readings");
            rig.check.trimmed = None;
            let checked = rig.check.once(rig.start, used, || (), &rig.requests);
            assert_eq!((checked.used, checked.unread), (None, told));
            assert_eq!(checked.sleep, SHORTEST_SLEEP);
            assert!(checked.stopped.is_none() && checked.warn.is_none());
        }
        assert_eq!(rig.at(5, 1800), [0], "read again");
    }

    #[test]
    fn a_warning_is_told_once_until_memory_is_below_it() {
        let requests = Requests::default();
        let all = [5, 40, 10, 20].map(|held| {
            let request = requests.enter(&format!("/{held}"), "id");
            request.handle().add(held as i64);
            request
        });
        let mut check = Check::new(Marks::of(2304 * MIB));
        let mut warned = |used: u64| {
            let checked = check.once(Instant::now(), || Some(used * MIB), || (), &requests);
            let largest = checked.warn?.into_iter().map(|one| one.bytes);
            Some(largest.collect::<Vec<_>>())
        };
        assert_eq!(warned(1152), None);
        assert_eq!(warned(1153), Some(vec![40, 20, 10]));
        assert_eq!(warned(1700), None, "once");
        assert_eq!(warned(1152), None);
        assert_eq!(warned(1153), Some(vec![40, 20, 10]));
        assert!(all.iter().all(|request| !request.is_stopped()));
    }

    fn found(files: &[(&str, &str)]) -> Option<u64> {
        found_limit(|path| {
            let text = files.iter().find(|(name, _)| Path::new(name) == path);
            text.map(|(_, text)| text.to_string())
        })
    }

    #[test]
    fn the_limit_is_the_smallest_of_the_groups() {
        const MOUNTS: &str = "/proc/self/mountinfo";
        const OWN: &str = "/proc/self/cgroup";
        let machine = ("/proc/meminfo", "MemFree: 7 kB\nMemTotal:       1000 kB\n");
        let mounted = |root: &str| {
            format!(
                "30 1 8:1 / / rw - ext4 /dev/sda rw\n48 30 0:30 {root} /cg rw,nosuid shared:7 - cgroup2 cgroup2 rw\n"
            )
        };
        let whole = mounted("/");
        // A finite group above an unlimited one, and the other way round.
        let above = [
            machine,
            (MOUNTS, whole.as_str()),
            (OWN, "0::/a/b\n"),
            ("/cg/a/b/memory.max", "max\n"),
            ("/cg/a/memory.max", "4096\n"),
        ];
        assert_eq!(found(&above), Some(4096));
        let mut own = above;
        own[3].1 = "2048\n";
        assert_eq!(found(&own), Some(2048));
        let mut unlimited = above;
        unlimited[4].1 = "max\n";
        assert_eq!(found(&unlimited), Some(1000 * 1024), "the machine's");
        let mut larger = above;
        larger[4].1 = "9999999999\n";
        assert_eq!(found(&larger), Some(1000 * 1024), "the machine has less");
        // Only the group's own part of the tree is mounted.
        let part = mounted("/box/one");
        let own_part = [
            machine,
            (MOUNTS, part.as_str()),
            (OWN, "0::/box/one/child\n"),
            ("/cg/child/memory.max", "512\n"),
            ("/cg/memory.max", "4096\n"),
        ];
        assert_eq!(found(&own_part), Some(512));
        // Its group is outside the part, or shown from inside.
        for own in ["0::/other\n", "0::/\n", "0::/../x\n"] {
            let mut outside = own_part;
            outside[2].1 = own;
            assert_eq!(found(&outside), Some(4096), "{own}");
        }
        assert_eq!(found(&[]), None);
    }

    /// Version 1: the memory controller's own line and mount, beside version
    /// 2's, which has no limits then.
    #[test]
    fn the_limit_of_a_version_1_group_is_found() {
        let mounts = |root: &str| {
            format!(
                "30 1 8:1 / / rw - ext4 /dev/sda rw\n\
                 31 30 0:26 / /cg/unified rw shared:8 - cgroup2 cgroup2 rw\n\
                 32 30 0:27 /cpu /cg/cpu rw shared:9 - cgroup cgroup rw,cpu,cpuacct\n\
                 33 30 0:28 {root} /cg/memory rw shared:10 - cgroup cgroup rw,memory\n"
            )
        };
        let (whole, part) = (mounts("/"), mounts("/box"));
        let own = "11:cpu,cpuacct:/box/one\n4:memory:/box/one\n0::/box/one\n";
        let files = [
            ("/proc/meminfo", "MemTotal:       1000 kB\n"),
            ("/proc/self/mountinfo", whole.as_str()),
            ("/proc/self/cgroup", own),
            // What a group without a limit says.
            (
                "/cg/memory/box/one/memory.limit_in_bytes",
                "9223372036854771712\n",
            ),
            ("/cg/memory/box/memory.limit_in_bytes", "4096\n"),
        ];
        assert_eq!(found(&files), Some(4096), "the one above");
        let mut mounted_part = files;
        mounted_part[1].1 = &part;
        mounted_part[3] = ("/cg/memory/one/memory.limit_in_bytes", "2048\n");
        assert_eq!(found(&mounted_part), Some(2048));
        let mut without = files;
        without[4].1 = files[3].1;
        assert_eq!(found(&without), Some(1000 * 1024), "the machine's");
    }

    /// Dropped with the work it stands in.
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// An explain-only request is not on the list, so it is no part of a
    /// share and is not ended; the same request served is.
    #[tokio::test]
    async fn an_explain_only_request_is_not_on_the_list() {
        let app: Router = guard(Router::new().route(
            "/api/v1/query",
            get(|| async { request_memory::current().is_some().to_string() }),
        ));
        for (explain, listed) in [("only", "false"), ("1", "true")] {
            let request = Request::builder()
                .uri("/api/v1/query")
                .header("x-pulsus-explain", explain);
            let request = request.body(Body::empty()).unwrap();
            let answer = app.clone().oneshot(request).await.unwrap();
            let body = axum::body::to_bytes(answer.into_body(), 4096).await;
            assert_eq!(body.unwrap(), listed, "{explain}");
        }
    }

    /// The body of an answer is made and freed for its request, by whoever
    /// polls it and whoever drops what it sent.
    #[tokio::test]
    async fn an_answer_counts_until_it_is_sent() {
        use http_body_util::BodyExt;
        const PART: usize = 1 << 20;
        let (told, meters) = std::sync::mpsc::channel();
        let app: Router = guard(Router::new().route(
            "/api/v1/query",
            get(move || async move {
                let request = request_memory::current().expect("a request");
                told.send(request.handle()).expect("the test waits");
                let part = |at: u8| {
                    let part = Bytes::from(vec![at; PART]);
                    std::future::ready(Ok::<_, std::io::Error>(part))
                };
                Body::from_stream(futures::stream::StreamExt::then(
                    futures::stream::iter(0..4),
                    part,
                ))
            }),
        ));
        let request = Request::builder().uri("/api/v1/query");
        let request = request.body(Body::empty()).unwrap();
        let answer = app.oneshot(request).await.unwrap();
        let meter = meters.recv().expect("the handler ran");
        let mut body = answer.into_body();
        let mut parts = Vec::new();
        while let Some(part) = body.frame().await {
            parts.push(part.expect("a part"));
            assert!(meter.signed() >= (parts.len() * PART) as i64);
        }
        drop(body);
        assert!(meter.signed() >= 4 * PART as i64, "sent, not freed yet");
        // By another request: the parts are not its own.
        let other = pulsus_meter::Meter::default();
        pulsus_meter::within(&other, || drop(parts));
        for (whose, meter) in [("its own", &meter), ("the other", &other)] {
            let left = meter.signed().unsigned_abs();
            assert!(left < 8 << 10, "{whose}: {left}");
        }
    }

    /// The answer to `path`, whose handler stops itself and then waits
    /// (`None`) or answers a status at once.
    async fn answered(path: &str, at_once: Option<StatusCode>) -> (StatusCode, String, String) {
        let gone = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&gone);
        let app: axum::Router = guard(axum::Router::new().route(
            path,
            get(move || async move {
                let _work = Dropped(seen);
                request_memory::current().expect("counted").stop();
                match at_once {
                    Some(status) => (status, "its own").into_response(),
                    None => std::future::pending().await,
                }
            }),
        ));
        let request = Request::builder().uri(path).body(Body::empty()).unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(5), app.oneshot(request));
        let answer = answer.await.expect("answered").unwrap();
        assert!(gone.load(Ordering::SeqCst), "{path}");
        let status = answer.status();
        let kind = ["content-type", "x-content-type-options"]
            .into_iter()
            .filter_map(|name| answer.headers().get(name)?.to_str().ok())
            .collect::<Vec<_>>()
            .join(", ");
        let body = axum::body::to_bytes(answer.into_body(), 4096)
            .await
            .unwrap();
        (status, kind, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn an_ended_request_answers_an_error_and_drops_its_work() {
        let connect = "/querier.v1.QuerierService/SelectSeries";
        for (path, status, kind, start) in [
            (
                "/api/v1/query_range",
                422,
                "application/json",
                "{\"status\":\"error\",\"errorType\":\"execution\",\"error\":\"query stopped",
            ),
            (
                "/api/logs/v1/query_range",
                422,
                "text/plain; charset=utf-8, nosniff",
                "query stopped",
            ),
            (
                "/loki/api/v1/query_range",
                422,
                "text/plain; charset=utf-8, nosniff",
                "query stopped",
            ),
            (
                "/api/traces/v1/search",
                422,
                "text/plain; charset=utf-8",
                "query stopped",
            ),
            // A tail that has not sent its 101 yet.
            (
                "/api/logs/v1/tail",
                422,
                "text/plain; charset=utf-8, nosniff",
                "query stopped",
            ),
            (
                connect,
                429,
                "application/json",
                "{\"code\":\"resource_exhausted\",\"message\":\"query stopped",
            ),
            (
                "/api/profiles/v1/labels",
                429,
                "application/json, nosniff",
                "{\"code\":\"resource_exhausted\",\"message\":\"query stopped",
            ),
        ] {
            let (got, got_kind, body) = answered(path, None).await;
            assert_eq!((got.as_u16(), got_kind.as_str()), (status, kind), "{path}");
            assert!(body.starts_with(start), "{path}: {body}");
        }
    }

    /// The limit and the memory used are told, the reading after the trim;
    /// and whoever stops a request, it is counted, once.
    #[test]
    fn memory_is_told_and_each_stop_is_counted_once() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let told = |name: &str| {
            let text = handle.render();
            let mut lines = text.lines().filter_map(|line| line.split_once(' '));
            let value = lines.find(|(one, _)| *one == name);
            value.map(|(_, value)| value.to_string())
        };
        let counted = || told("pulsus_memory_stopped_requests_total");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        metrics::with_local_recorder(&recorder, || {
            let limit = 2 << 30;
            let marks = Marks::of(limit);
            let requests = Requests::default();
            let largest = requests.enter("/q", "id");
            largest.handle().add(1 << 30);
            let mut check = Check::new(marks);
            // Before and after the trim; then no trim is due.
            for readings in [vec![marks.last, marks.mark + 1], vec![marks.mark + 1]] {
                let mut readings = readings.into_iter();
                let used = || Some(readings.next().expect("a reading"));
                let now = Instant::now();
                check.once(now, used, || {}, &requests).tell(limit);
            }
            assert!(largest.is_stopped());
            assert_eq!(told("pulsus_memory_limit_bytes"), Some(limit.to_string()));
            let used = (marks.mark + 1).to_string();
            assert_eq!(told("pulsus_memory_used_bytes"), Some(used));
            // Not read: the gauge keeps what was.
            check
                .once(Instant::now(), || None, || {}, &requests)
                .tell(limit);
            let used = (marks.mark + 1).to_string();
            assert_eq!(told("pulsus_memory_used_bytes"), Some(used));
            assert_eq!(counted().as_deref(), Some("1"));
            let ask = |answer: axum::routing::MethodRouter| {
                let app: Router = guard(Router::new().route("/api/v1/query", answer));
                let request = Request::builder().uri("/api/v1/query");
                let request = request.body(Body::empty()).unwrap();
                let refused = runtime.block_on(app.oneshot(request)).unwrap();
                assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
            };
            // Its refusal does not count it again.
            ask(get(|| async {
                request_memory::current().expect("counted").stop();
                request_memory::pause().await;
            }));
            assert_eq!(counted().as_deref(), Some("1"));
            // One that stops itself asks twice and is refused once.
            ask(get(|| async {
                request_memory::set_last(1);
                assert!(!request_memory::fits(1) && !request_memory::fits(1));
                request_memory::set_last(u64::MAX);
                request_memory::pause().await;
            }));
            assert_eq!(counted().as_deref(), Some("2"));
        });
    }

    /// The body of an answer that nobody reads still holds its request's
    /// memory; its size is still told.
    #[tokio::test]
    async fn an_answer_not_sent_yet_has_not_let_go() {
        let held = Arc::new(std::sync::Mutex::new(std::sync::Weak::new()));
        let seen = Arc::clone(&held);
        let answer = move || async move {
            let request = request_memory::current().expect("counted");
            *seen.lock().unwrap() = Arc::downgrade(&request.handle());
            "an answer"
        };
        let app: Router = guard(Router::new().route("/api/v1/query", get(answer)));
        let request = Request::builder().uri("/api/v1/query");
        let request = request.body(Body::empty()).unwrap();
        let answer = app.oneshot(request).await.unwrap();
        let held = held.lock().unwrap().clone();
        assert_eq!(answer.body().size_hint().exact(), Some(9));
        assert_eq!(held.strong_count(), 1, "the body's");
        let body = axum::body::to_bytes(answer.into_body(), 4096).await;
        assert_eq!(body.unwrap(), "an answer");
        assert_eq!(held.strong_count(), 0);
    }

    #[tokio::test]
    async fn a_stopped_requests_own_error_is_replaced_and_its_answer_kept() {
        let path = "/api/v1/query_range";
        for own in [400, 422, 503] {
            let own = StatusCode::from_u16(own).unwrap();
            let (status, _, body) = answered(path, Some(own)).await;
            assert_eq!(status, 422);
            assert!(body.contains("query stopped"), "{own}: {body}");
        }
        // 101: a live tail that is connected.
        for own in [101, 200, 302] {
            let own = StatusCode::from_u16(own).unwrap();
            let (status, _, body) = answered(path, Some(own)).await;
            assert_eq!((status, body.as_str()), (own, "its own"));
        }
    }
}
