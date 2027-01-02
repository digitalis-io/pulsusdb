//! Issue #1043: a bill is committed and checked, through the binary over one
//! ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test costql_commit_live
//! ```

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_single.rs"]
mod costql_single;
#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::time::{Duration, Instant};

use pulsus_catalogue::claim::{self, CatalogueTables};
use pulsus_clickhouse::{ChClient, QuerySettings};
use pulsus_costql::focus::Version;
use pulsus_delivery::catalogue::{DigestRow, StepRow, part_digests};
use serde_json::{Value, json};

use costql::bill_lines::BillLines;
use costql::{
    OTHER5, PUSH5, SEQUENCE, Server, Statements, agent_file, agent_manifest, call, delivery,
    envelope, import_of, manifest_path, source, sums, view, with, with_active, with_faults,
    with_sums,
};
use costql_single::{
    DELIVERY, LINES, OF_T1, OF_T2, clickhouse_address, client, lines_held, of_import,
    put_old_import, spawn, spawn_at, tables, value, wait_for_publication,
};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};

const DIGESTS: &str = "read cost_import_digests";
const EPOCH: &str = "read newest_epoch";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

/// A bill of five lines that the cost agent wrote, as one part and as three.
struct Bill {
    tenant: &'static str,
    /// The import that [`DELIVERY`] makes for the tenant.
    import: &'static str,
    /// The billing account of its lines.
    account: &'static str,
    files: &'static str,
    hash: &'static str,
    billed: &'static str,
    effective: &'static str,
}

const OF_BOTH: [Bill; 2] = [
    Bill {
        tenant: "t1",
        import: OF_T1,
        account: "A",
        files: "push5",
        hash: PUSH5,
        billed: "11.691500000000",
        effective: "18.891500000000",
    },
    Bill {
        tenant: "t2",
        import: OF_T2,
        account: "B",
        files: "other5",
        hash: OTHER5,
        billed: "16.250000000000",
        effective: "15.000000000000",
    },
];

impl Bill {
    fn sums(&self) -> String {
        sums("USD", self.billed, self.effective)
    }

    fn whole(&self) -> Vec<u8> {
        agent_file(&format!("{}-1", self.files))
    }

    /// The same lines, two a part.
    fn by_twos(&self) -> [Vec<u8>; 3] {
        [1, 2, 3].map(|part| agent_file(&format!("{}by2-{part}", self.files)))
    }

    fn delivery(&self, delivery_id: &str, per_part: u64) -> Value {
        billed(&delivery(delivery_id, self.hash, 5, per_part), &self.sums())
    }

    fn validation(&self, delivery_id: &str, per_part: u64) -> Value {
        only_checked(&self.delivery(delivery_id, per_part))
    }

    /// Sends it under `delivery_id` in one part.
    fn send(&self, server: &Server, delivery_id: &str) -> String {
        let body = self.delivery(delivery_id, 1_000_000);
        send(server, self.tenant, &body, &[self.whole()])
    }

    /// The answer for it, once it is checked.
    fn validated(&self, import: &str) -> String {
        let shown = view(Some(import), "validated", 1_000_000, &[1], None);
        with_sums(&shown, &self.sums())
    }

    /// The answer for it once it is published.
    fn published(&self, import: &str) -> String {
        published(&self.validated(import), SEQUENCE)
    }
}

/// The answer of a checked import, once that is published with `sequence`.
fn published(validated: &str, sequence: &str) -> String {
    let shown = validated.replace(r#""state":"validated""#, r#""state":"published""#);
    with_active(&shown, sequence)
}

/// `delivery` with these control totals.
fn billed(delivery: &Value, sums: &str) -> Value {
    let sums: Value = serde_json::from_str(sums).expect("the sums");
    with(delivery, json!({"control_totals": sums}))
}

/// `delivery` as a trial run.
fn only_checked(delivery: &Value) -> Value {
    with(
        delivery,
        json!({"validate_only": true, "manifest": agent_manifest(1)}),
    )
}

/// Creates an import of `gcp-main` and sends its parts.
fn send(server: &Server, tenant: &str, delivery: &Value, files: &[Vec<u8>]) -> String {
    send_of(server, tenant, "gcp-main", delivery, files)
}

fn send_of(
    server: &Server,
    tenant: &str,
    source_id: &str,
    delivery: &Value,
    files: &[Vec<u8>],
) -> String {
    let import = import_of(&server.create_of(tenant, source_id, delivery), 201);
    for (part, file) in (1..).zip(files) {
        let reply = server.part(tenant, &import, part, file);
        assert_eq!(reply.status, 200, "part {part}: {}", reply.body);
    }
    import
}

/// A fault in an answer: its part, line, column and check.
type ShownFault = (Option<u64>, u64, &'static str, &'static str);

/// How an import ends that was sent as a whole.
struct Ends<'a> {
    per_part: u64,
    parts: &'a [u64],
    /// The faults of its parts, and those that the check adds.
    of_parts: &'a [ShownFault],
    of_check: &'a [ShownFault],
    /// As the answer has them: `null` is none.
    sums: &'a str,
    /// With which it is published, if it is.
    sequence: Option<&'a str>,
}

impl<'a> Ends<'a> {
    /// Without a fault, and published.
    fn good(per_part: u64, parts: &'a [u64], sums: &'a str) -> Self {
        Ends {
            per_part,
            parts,
            of_parts: &[],
            of_check: &[],
            sums,
            sequence: Some(SEQUENCE),
        }
    }

    /// Commits `import` and waits for its check: each answer is exactly this.
    async fn follow(&self, server: &Server, client: &ChClient, tenant: &str, import: &str) {
        let shown =
            |state: &str, reason| view(Some(import), state, self.per_part, self.parts, reason);
        let before = server.import(tenant, import);
        let receiving = with_faults(&shown("receiving", None), self.of_parts);
        assert_eq!((before.status, before.body), (200, receiving));
        let commit = server.commit(tenant, import);
        let committed = with_faults(&shown("committed", None), self.of_parts);
        assert_eq!((commit.status, commit.body), (202, committed));
        let faults = [self.of_parts, self.of_check].concat();
        let ended = match faults[..] {
            [] => shown("validated", None),
            _ => with_faults(&shown("failed", Some("checks")), &faults),
        };
        let mut ended = with_sums(&ended, self.sums);
        wait_for_verdict(client, tenant, import).await;
        if let Some(sequence) = self.sequence {
            wait_for_publication(client, tenant, import).await;
            ended = published(&ended, sequence);
        }
        let shown = server.import(tenant, import);
        assert_eq!((shown.status, shown.body), (200, ended), "{tenant}");
    }
}

/// Waits 10 s at most for the check of `import` to end. No request asks for
/// it: one that comes as the check ends would begin it again.
async fn wait_for_verdict(client: &ChClient, tenant: &str, import: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !steps_of(client, tenant, import).await.contains("(2,") {
        assert!(Instant::now() < deadline, "{import}: no verdict");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// How the newest import of `gcp-main` stands in the list of sources.
fn listed(server: &Server, tenant: &str) -> String {
    let health = server.health(tenant);
    let (_, state) = health
        .iter()
        .find(|(source_id, _)| source_id == "gcp-main")
        .expect("the source");
    state.clone()
}

/// Three lines of 12 in the middle and 1 before and after, the second
/// allocated to a service that is not named, or is.
fn allocated(currency: &str, service: Option<&str>) -> Vec<u8> {
    BillLines::new(Version::V1_5, 3)
        .with_all("BillingCurrency", Some(currency))
        .with("BilledCost", &[Some("1"), Some("12"), Some("1")])
        .with("AllocatedMethodId", &[None, Some("by-hours"), None])
        .with("AllocatedServiceName", &[None, service, None])
        .to_parquet()
}

/// A line of `first` and one in EUR.
fn two_currencies(first: &str) -> Vec<u8> {
    BillLines::new(Version::V1_5, 2)
        .with("BillingCurrency", &[Some(first), Some("EUR")])
        .to_parquet()
}

/// T8.
#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_is_checked() {
    skip_unless_live!();
    let port = 31_074;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_commit_it_checks"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server = spawn_at(port, &database, &proxy.address.to_string());
    let mut sent = Statements::default();
    for bill in &OF_BOTH {
        server.with_source(bill.tenant);
    }

    // D1, and the list while the check is held back.
    for bill in &OF_BOTH {
        let Bill { tenant, import, .. } = *bill;
        assert_eq!(bill.send(&server, DELIVERY), import);
        proxy.lay(DIGESTS, Fault::Delay);
        let commit = sent.of(server.commit(tenant, import), 202, 5, "a commit");
        let committed = view(Some(import), "committed", 1_000_000, &[1], None);
        assert_eq!(commit.body, committed);
        proxy.wait_arrived(DIGESTS);
        let shown = sent.of(server.import(tenant, import), 200, 2, "the import");
        assert_eq!(shown.body, committed);
        assert_eq!(listed(&server, tenant), "committed");
        proxy.lay(EPOCH, Fault::Delay);
        proxy.let_go(DIGESTS);
        proxy.wait_arrived(EPOCH);
        let checked = sent.of(server.import(tenant, import), 200, 3, "it is checked");
        assert_eq!(checked.body, bill.validated(import));
        assert_eq!(listed(&server, tenant), "validated");
        sent.of_check(import, 4);
        let again = sent.of(server.commit(tenant, import), 202, 3, "a commit again");
        assert_eq!(again.body, bill.validated(import));
        proxy.let_go(EPOCH);
        wait_for_publication(&client, tenant, import).await;
        sent.of_publication(import, 7);
        let shown = server.import(tenant, import);
        assert_eq!((shown.status, shown.body), (200, bill.published(import)));
        assert_eq!(listed(&server, tenant), "published");
    }

    // D2.
    for bill in &OF_BOTH {
        let tenant = bill.tenant;
        let body = bill.delivery("by-twos", 2);
        let [first, second, third] = bill.by_twos();
        let import = send(&server, tenant, &body, &[first, second]);
        let refused = sent.of(server.commit(tenant, &import), 409, 2, "a part is missing");
        assert_eq!(
            refused.body,
            r#"{"status":"error","errorType":"conflict","error":"1 of 3 parts are missing","missing_parts":[3]}"#
        );
        assert_eq!(listed(&server, tenant), "receiving");
        let again = server.create(tenant, &body);
        let held = view(Some(&import), "receiving", 2, &[1, 2], None);
        assert_eq!((again.status, again.body), (200, held));
        assert_eq!(server.part(tenant, &import, 3, &third).status, 200);
        Ends::good(2, &[1, 2, 3], &bill.sums())
            .follow(&server, &client, tenant, &import)
            .await;
        sent.of_check(&import, 6);
    }

    // D3: another bill's part with as many lines, and with one less.
    let mixed = [
        ("19.190000000000", "18.690000000000"),
        ("8.751500000000", "15.201500000000"),
    ];
    for (i, (billed, effective)) in mixed.into_iter().enumerate() {
        let (bill, other) = (&OF_BOTH[i], &OF_BOTH[1 - i]);
        let tenant = bill.tenant;
        let [first, _, third] = bill.by_twos();
        let [_, others, _] = other.by_twos();
        let body = bill.delivery("as-many-lines", 2);
        let files = [first.clone(), others, third.clone()];
        let import = send(&server, tenant, &body, &files);
        Ends {
            per_part: 2,
            parts: &[1, 2, 3],
            of_parts: &[],
            of_check: &[
                (None, 0, "", "content_hash"),
                (None, 0, "BilledCost", "control_totals"),
                (None, 0, "EffectiveCost", "control_totals"),
            ],
            sums: &sums("USD", billed, effective),
            sequence: None,
        }
        .follow(&server, &client, tenant, &import)
        .await;
        assert_eq!(listed(&server, tenant), "failed");

        let body = bill.delivery("one-line-less", 2);
        let import = send(&server, tenant, &body, &[first, third.clone(), third]);
        Ends {
            per_part: 2,
            parts: &[1, 2, 3],
            of_parts: &[(Some(2), 0, "", "row_count")],
            of_check: &[],
            sums: "null",
            sequence: None,
        }
        .follow(&server, &client, tenant, &import)
        .await;
        sent.of_check(&import, 3);
    }

    // D4, and D5 with a currency that no line has.
    for bill in &OF_BOTH {
        let declared = bill.delivery("another-sum", 1_000_000);
        let declared = billed(&declared, &sums("USD", "91", bill.effective));
        let and_euros = bill.delivery("and-euros", 1_000_000);
        let mut of_two: Value = serde_json::from_str(&bill.sums()).expect("the sums");
        of_two["EUR"] = json!({"billed": "0", "effective": "0"});
        let and_euros = with(&and_euros, json!({"control_totals": of_two}));
        let on_both: &[ShownFault] = &[
            (None, 0, "BilledCost", "control_totals"),
            (None, 0, "EffectiveCost", "control_totals"),
        ];
        for (body, of_check) in [(declared, &on_both[..1]), (and_euros, on_both)] {
            let import = send(&server, bill.tenant, &body, &[bill.whole()]);
            Ends {
                per_part: 1_000_000,
                parts: &[1],
                of_parts: &[],
                of_check,
                sums: &bill.sums(),
                sequence: None,
            }
            .follow(&server, &client, bill.tenant, &import)
            .await;
        }
        assert_eq!(listed(&server, bill.tenant), "failed");
    }

    // D5 with a currency that the create does not name.
    for (tenant, first, hash) in [
        (
            "t1",
            "USD",
            "e21f9ba5d3902adb1b2acc1b8408f01c1bc31f82acb39a1ee3e9b28204aa7b98",
        ),
        (
            "t2",
            "GBP",
            "8103de6ac1c61e6290f7fc3dde94466a3e835605607e2415e5b516668db7bd01",
        ),
    ] {
        let one = "1.000000000000";
        let body = delivery("in-euros-too", hash, 2, 1_000_000);
        let body = billed(&body, &sums(first, one, one));
        let import = send(&server, tenant, &body, &[two_currencies(first)]);
        let of_both = ["EUR", first]
            .map(|currency| format!(r#""{currency}":{{"billed":"{one}","effective":"{one}"}}"#));
        Ends {
            per_part: 1_000_000,
            parts: &[1],
            of_parts: &[],
            of_check: &[
                (None, 0, "BilledCost", "control_totals"),
                (None, 0, "EffectiveCost", "control_totals"),
            ],
            sums: &format!("{{{}}}", of_both.join(",")),
            sequence: None,
        }
        .follow(&server, &client, tenant, &import)
        .await;
    }

    // D6, D8 and D9.
    for (tenant, currency, hash) in [
        (
            "t1",
            "GBP",
            "e3609136dc614dcb8a8299c8bde8d190218d0f6eb1ae97e023e900695dd13cf4",
        ),
        (
            "t2",
            "CHF",
            "8a848eaab4ada90a1de3dd323d346c1b20e85279c1c80329b85cd21ed34d92c7",
        ),
    ] {
        let sums = sums(currency, "14.000000000000", "3.000000000000");
        let body = billed(&delivery("allocated", &"0".repeat(64), 3, 1000), &sums);
        let import = send(&server, tenant, &body, &[allocated(currency, None)]);
        Ends {
            per_part: 1000,
            parts: &[1],
            of_parts: &[(Some(1), 2, "AllocatedServiceName", "allocated_service")],
            of_check: &[],
            sums: "null",
            sequence: None,
        }
        .follow(&server, &client, tenant, &import)
        .await;
        let before = [server.import(tenant, &import), server.sources(tenant)];
        let rows = format!("FROM cost_imports WHERE {}", of_import(tenant, &import));
        let content = value(&client, "content", &rows).await;

        let mended = with(&body, json!({"content_hash": hash}));
        let conflict = server.create(tenant, &mended);
        let reason = Some("sequence_conflict");
        let quarantined = view(None, "quarantined", 1000, &[], reason);
        assert_eq!((conflict.status, conflict.body), (409, quarantined));
        let after = [server.import(tenant, &import), server.sources(tenant)];
        assert_eq!(
            after.each_ref().map(|reply| &reply.body),
            before.each_ref().map(|reply| &reply.body)
        );
        assert_eq!(value(&client, "content", &rows).await, content);

        let mended = with(
            &mended,
            json!({"delivery_id": "mended", "sequence": [1, 1_794_758_400_000_001_u64, 4200]}),
        );
        let service = allocated(currency, Some("Compute Engine"));
        let import = send(&server, tenant, &mended, &[service]);
        Ends {
            sequence: Some("[1,1794758400000001,4200]"),
            ..Ends::good(1000, &[1], &sums)
        }
        .follow(&server, &client, tenant, &import)
        .await;
        assert_eq!(listed(&server, tenant), "published");
    }

    // D6a: a source of the other bill's account.
    for (i, bill) in OF_BOTH.iter().enumerate() {
        let tenant = bill.tenant;
        let others = format!(r#"["{}"]"#, OF_BOTH[1 - i].account);
        let narrow = source("gcp-narrow", 24).replace(r#"["A","B"]"#, &others);
        assert_eq!(server.register(tenant, &narrow).status, 201);
        let reply = server.register_manifest(tenant, "gcp-narrow", 1);
        assert_eq!(reply.status, 201, "{}", reply.body);
        let scope = json!({"scope": [OF_BOTH[1 - i].account, "202611", "2026-11-15"]});
        for body in [
            bill.delivery("another-account", 1_000_000),
            bill.validation("another-account", 1_000_000),
        ] {
            let body = with(&body, scope.clone());
            let import = send_of(&server, tenant, "gcp-narrow", &body, &[bill.whole()]);
            Ends {
                per_part: 1_000_000,
                parts: &[1],
                of_parts: &[1, 2, 3, 4, 5]
                    .map(|line| (Some(1), line, "BillingAccountId", "account_scope")),
                of_check: &[],
                sums: "null",
                sequence: None,
            }
            .follow(&server, &client, tenant, &import)
            .await;
        }
    }

    // D6b and D7.
    for bill in &OF_BOTH {
        let tenant = bill.tenant;
        let [first, _, third] = bill.by_twos();
        let lacks = BillLines::new(Version::V1_5, 2)
            .without("BillingCurrency")
            .to_parquet();
        let body = bill.delivery("no-currency", 2);
        let import = send(&server, tenant, &body, &[first, lacks, third]);
        Ends {
            per_part: 2,
            parts: &[1, 2, 3],
            of_parts: &[(Some(2), 0, "BillingCurrency", "missing_column")],
            of_check: &[],
            sums: "null",
            sequence: None,
        }
        .follow(&server, &client, tenant, &import)
        .await;

        let nothing = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let empty = with(
            &delivery("no-lines", nothing, 1, 1000),
            json!({"row_count": 0, "part_count": 0}),
        );
        let import = send(&server, tenant, &empty, &[]);
        Ends::good(1000, &[], "{}")
            .follow(&server, &client, tenant, &import)
            .await;
        sent.of_check(&import, 3);
    }

    // D10: revision 2 is created after revision 3 of its scope.
    for bill in &OF_BOTH {
        let tenant = bill.tenant;
        let [third, second] = [3, 2].map(|revision| {
            with(
                &bill.delivery(&format!("revision-{revision}"), 1_000_000),
                json!({"scope": ["A", "revisions", "2026-11-15"], "sequence": [1, revision, 4200]}),
            )
        });
        assert_eq!(listed(&server, tenant), "published");
        let import = send(&server, tenant, &third, &[bill.whole()]);
        assert_eq!(listed(&server, tenant), "receiving");
        assert_eq!(server.commit(tenant, &import).status, 202);
        let ended = published(&bill.validated(&import), "[1,3,4200]");
        assert_eq!(server.ended(tenant, &import).body, ended);
        let stale = server.create(tenant, &second);
        let import = import_of(&stale, 409);
        let reason = Some("stale_sequence");
        let quarantined = view(Some(&import), "quarantined", 1_000_000, &[], reason);
        assert_eq!(stale.body, with_active(&quarantined, "[1,3,4200]"));
        assert_eq!(listed(&server, tenant), "quarantined");
    }

    // D15: a trial run, whose lines are kept nowhere.
    for bill in &OF_BOTH {
        let tenant = bill.tenant;
        let stands = bill.send(&server, "before-the-trials");
        let trial = bill.validation("trial", 1_000_000);
        let wrong = with(&trial, json!({"content_hash": "0".repeat(64)}));
        for (body, of_check) in [
            (trial, &[][..]),
            (wrong, &[(None, 0, "", "content_hash")][..]),
        ] {
            let import = send(&server, tenant, &body, &[bill.whole()]);
            Ends {
                per_part: 1_000_000,
                parts: &[1],
                of_parts: &[],
                of_check,
                sums: &bill.sums(),
                sequence: None,
            }
            .follow(&server, &client, tenant, &import)
            .await;
            assert_eq!(lines_held(&client, tenant, &import).await, "(0,0)");
            assert_eq!(listed(&server, tenant), "receiving");
        }
        assert_eq!(lines_held(&client, tenant, &stands).await, "(5,5)");
    }

    sent.assert_sent(&client, database.name()).await;
    digests_are_each_tenants_own(&client, &tables(&database)).await;
}

/// One batch ID under two tenants.
async fn digests_are_each_tenants_own(client: &ChClient, tables: &CatalogueTables) {
    let batch_id = (7, 7);
    for (own, tenant) in [(3, "s1"), (4, "s2")] {
        let row = DigestRow {
            tenant_id: tenant.to_owned(),
            batch_id,
            first_row: 1,
            digests: vec![own; 32],
            arrived_at: 1_794_819_600,
        };
        client
            .insert_block_with("cost_import_digests", &[row], &QuerySettings::new())
            .await
            .expect("the digests are stored");
    }
    for (own, tenant) in [(3, "s1"), (4, "s2")] {
        let mut read = Vec::new();
        let take = |first_row, digests: &[u8]| read.push((first_row, digests.to_vec()));
        part_digests(client, tables, tenant, batch_id, take)
            .await
            .expect("the digests");
        assert_eq!(read, [(1, vec![own; 32])], "{tenant}");
    }
}

/// `columns` of every line of `import`, in order.
async fn stored_lines(client: &ChClient, tenant: &str, import: &str, columns: &str) -> String {
    let held = of_import(tenant, import);
    let rows = format!(
        "FROM (SELECT ({columns}) AS line FROM {LINES} WHERE tenant_id = '{tenant}' \
         AND batch_id IN (SELECT batch_id FROM cost_import_parts WHERE {held}) \
         ORDER BY row_ordinal)"
    );
    value(client, "groupArray(line)", &rows).await
}

/// The case IM1: a unit price times a quantity is not the cost.
fn rounded_prices() -> BillLines {
    BillLines::new(Version::V1_5, 2)
        .with("ContractedUnitPrice", &[Some("0.00292353"), Some("1.00")])
        .with("PricingQuantity", &[Some("20.06066639"), Some("100")])
        .with("ContractedCost", &[Some("0.058648"), Some("90")])
}

/// The case IM2: a correction whose list price is not known.
fn correction() -> BillLines {
    const JANUARY: i64 = 1_767_225_600;
    const FEBRUARY: i64 = 1_769_904_000;
    const MARCH: i64 = 1_772_323_200;
    const EIGHT: i64 = JANUARY + 8 * 3600;
    let begins = [JANUARY, FEBRUARY, FEBRUARY].map(Some);
    let costs = [Some("10"), Some("-10"), Some("5")];
    BillLines::new(Version::V1_5, 3)
        .with_times("BillingPeriodStart", &begins)
        .with_times("BillingPeriodEnd", &[FEBRUARY, MARCH, MARCH].map(Some))
        .with_times("ChargePeriodStart", &[Some(EIGHT); 3])
        .with_times("ChargePeriodEnd", &[Some(EIGHT + 3600); 3])
        .with("PricingQuantity", &[Some("10"), Some("-10"), Some("10")])
        .with("ListCost", &[Some("10"), Some("-10"), Some("0")])
        .with("BilledCost", &costs)
        .with("ContractedCost", &costs)
        .with("EffectiveCost", &costs)
        .with("x_AgentRule", &[None, None, Some("R1c")])
}

/// The case IM3: names that are null on the lines their source declares.
fn without_names() -> BillLines {
    let costs = [Some("12"), Some("-0.01"), Some("1.50"), Some("100")];
    BillLines::new(Version::V1_5, 4)
        .with(
            "ChargeCategory",
            &[
                Some("Tax"),
                Some("Adjustment"),
                Some("Usage"),
                Some("Usage"),
            ],
        )
        .with("BilledCost", &costs)
        .with("EffectiveCost", &costs)
        .with(
            "ServiceName",
            &[None, None, Some("Cloud SQL"), Some("Compute Engine")],
        )
        .with(
            "InvoiceIssuerName",
            &[
                Some("Google Cloud"),
                Some("Google Cloud"),
                None,
                Some("Google Cloud"),
            ],
        )
        .with(
            "x_TransactionType",
            &[None, None, Some("THIRD_PARTY_AGENCY"), None],
        )
}

/// T9.
#[tokio::test(flavor = "multi_thread")]
async fn the_hand_cases() {
    skip_unless_live!();
    let port = 31_075;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_commit_it_cases"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let unsupplied = json!([
        {"column": "ListCost", "rows": [[{"column": "x_AgentRule", "is": "=", "value": "R1c"}]]},
        {"column": "ServiceName", "rows": [[{"column": "ServiceName", "is": "null"}]]},
        {"column": "InvoiceIssuerName", "rows": [[
            {"column": "x_TransactionType", "is": "=", "value": "THIRD_PARTY_AGENCY"}
        ]]},
    ]);
    let of_version = |version| with(&agent_manifest(version), json!({"unsupplied": unsupplied}));
    let register = |tenant: &str, version| {
        let path = manifest_path("gcp-main", version);
        let headers = [("x-scope-orgid", tenant)];
        let manifest = of_version(version).to_string();
        call(server.port, "PUT", &path, &headers, manifest)
    };
    for tenant in ["t1", "t2"] {
        let reply = server.register(tenant, &source("gcp-main", 24));
        assert_eq!(reply.status, 201, "{}", reply.body);
        let reply = register(tenant, 1);
        assert_eq!(reply.status, 201, "{}", reply.body);
    }
    let [of_t1, of_t2] = &OF_BOTH;

    for (case, lines, count, hash, billed_sums, columns, stored) in [
        (
            "IM1",
            rounded_prices(),
            2,
            "d2294f4c4d2595280086e28dadfdb6d3869eeb3bf0d391ea56a866d4e66461d9",
            sums("USD", "2.000000000000", "2.000000000000"),
            "ContractedCost, ContractedUnitPrice, PricingQuantity",
            "[(0.058648,0.00292353,20.06066639),(90,1,100)]",
        ),
        (
            "IM2",
            correction(),
            3,
            "cd1f253248d310ce36f6326cd682bd22ce6c82a6916d3a31dbb8301ab8e3109a",
            sums("USD", "5.000000000000", "5.000000000000"),
            "ListCost, BilledCost",
            "[(10,10),(-10,-10),(NULL,5)]",
        ),
        (
            "IM3",
            without_names(),
            4,
            "929b1dc80a331289dc8a708dec2faab72ffcc543d29c7e6e71e929d4d338cbb5",
            sums("USD", "113.490000000000", "113.490000000000"),
            "BilledCost, ServiceName, InvoiceIssuerName",
            "[(12,NULL,'Google Cloud'),(-0.01,NULL,'Google Cloud'),\
             (1.5,'Cloud SQL',NULL),(100,'Compute Engine','Google Cloud')]",
        ),
    ] {
        let body = billed(&delivery(case, hash, count, 1_000_000), &billed_sums);
        let import = send(&server, "t1", &body, &[lines.to_parquet()]);
        Ends::good(1_000_000, &[1], &billed_sums)
            .follow(&server, &client, "t1", &import)
            .await;
        let import_of_t2 = of_t2.send(&server, case);
        Ends::good(1_000_000, &[1], &of_t2.sums())
            .follow(&server, &client, "t2", &import_of_t2)
            .await;
        let lines = stored_lines(&client, "t1", &import, columns).await;
        assert_eq!(lines, stored, "{case}");
    }

    // IM3's second delivery.
    let no_issuer = BillLines::new(Version::V1_5, 1)
        .with("InvoiceIssuerName", &[None])
        .to_parquet();
    let body = delivery("IM3-second", &"0".repeat(64), 1, 1_000_000);
    let import = send(&server, "t1", &body, &[no_issuer]);
    Ends {
        per_part: 1_000_000,
        parts: &[1],
        of_parts: &[(Some(1), 1, "InvoiceIssuerName", "not_null")],
        of_check: &[],
        sums: "null",
        sequence: None,
    }
    .follow(&server, &client, "t1", &import)
    .await;

    // DL18: the lines are not those whose hash the create names.
    for bill in &OF_BOTH {
        for body in [
            bill.delivery("DL18", 1_000_000),
            bill.validation("DL18", 1_000_000),
        ] {
            let body = with(&body, json!({"content_hash": "1".repeat(64)}));
            let import = send(&server, bill.tenant, &body, &[bill.whole()]);
            Ends {
                per_part: 1_000_000,
                parts: &[1],
                of_parts: &[],
                of_check: &[(None, 0, "", "content_hash")],
                sums: &bill.sums(),
                sequence: None,
            }
            .follow(&server, &client, bill.tenant, &import)
            .await;
        }
    }

    // DL22: a trial under version 3, which nobody has registered.
    let trial = with(
        &of_t1.delivery("DL22", 1_000_000),
        json!({"mapping_version": 3, "validate_only": true, "manifest": of_version(3)}),
    );
    let import = send(&server, "t1", &trial, &[of_t1.whole()]);
    Ends {
        sequence: None,
        ..Ends::good(1_000_000, &[1], &of_t1.sums())
    }
    .follow(&server, &client, "t1", &import)
    .await;
    let again = server.create("t1", &trial);
    let validated = of_t1.validated(&import);
    assert_eq!((again.status, again.body), (200, validated));
    let edited = with(&of_version(3), json!({"resource_id": {"unique": true}}));
    let edited = with(&trial, json!({"manifest": edited}));
    assert_ne!(import_of(&server.create("t1", &edited), 201), import);
    let not_billed = BillLines::new(Version::V1_5, 2)
        .with("BilledCost", &[Some("1"), None])
        .to_parquet();
    let body = with(
        &trial,
        json!({"content_hash": "0".repeat(64), "row_count": 2}),
    );
    let import = send(&server, "t1", &body, &[not_billed]);
    Ends {
        per_part: 1_000_000,
        parts: &[1],
        of_parts: &[(Some(1), 2, "BilledCost", "not_null")],
        of_check: &[],
        sums: "null",
        sequence: None,
    }
    .follow(&server, &client, "t1", &import)
    .await;
    let registered = register("t1", 3);
    assert_eq!(registered.status, 201, "{}", registered.body);
}

/// How many rows each step of `import` has, with its outcome.
async fn steps_of(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    let steps = "arraySort(groupArray((step_number, outcome)))";
    let rows = format!("FROM cost_import_steps WHERE {held}");
    value(client, steps, &rows).await
}

/// T10. X stands behind the proxy, Y does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_has_one_answer() {
    skip_unless_live!();
    let port_x = 31_076;
    let port_y = 31_077;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_commit_it_answers"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server_x = spawn_at(port_x, &database, &proxy.address.to_string());
    let server_y = spawn(port_y, &database);
    let mut sent = Statements::default();
    for bill in &OF_BOTH {
        server_y.with_source(bill.tenant);
    }
    let [of_t1, of_t2] = &OF_BOTH;
    // X's pool closes its one server for a moment after a lost connection.
    let rest = || std::thread::sleep(Duration::from_millis(300));

    // K2, and a part sent again, while the check is held back and after it.
    for bill in &OF_BOTH {
        let tenant = bill.tenant;
        let files = bill.by_twos();
        let import = send(&server_x, tenant, &bill.delivery("by-twos", 2), &files);
        proxy.lay(DIGESTS, Fault::Delay);
        assert_eq!(server_x.commit(tenant, &import).status, 202);
        proxy.wait_arrived(DIGESTS);
        let committed = view(Some(&import), "committed", 2, &[1, 2, 3], None);
        let validated = view(Some(&import), "validated", 2, &[1, 2, 3], None);
        let validated = with_sums(&validated, &bill.sums());
        for (state, stands, statements) in
            [("committed", committed, 2), ("validated", validated, 3)]
        {
            if state == "validated" {
                proxy.lay(EPOCH, Fault::Delay);
                proxy.let_go(DIGESTS);
                proxy.wait_arrived(EPOCH);
            }
            let commit = server_x.commit(tenant, &import);
            let again = sent.of(commit, 202, statements, state);
            assert_eq!(again.body, stands);
            let part = server_x.part(tenant, &import, 2, &files[1]);
            let part = sent.of(part, 200, 2, state);
            assert_eq!(part.body, r#"{"part":2}"#);
            let part = server_x.part(tenant, &import, 2, &files[0]);
            let part = sent.of(part, 409, 2, state);
            let held = "IDEMPOTENCY_CONFLICT: part 2 is held with another SHA-256";
            assert_eq!(part.body, envelope("conflict", held));
        }
        proxy.let_go(EPOCH);
        let steps = steps_of(&client, tenant, &import).await;
        assert_eq!(steps, "[(1,'committed'),(2,'validated')]");
    }
    let wrong = with(
        &of_t1.delivery("wrong", 1_000_000),
        json!({"content_hash": "1".repeat(64)}),
    );
    let import = send(&server_y, "t1", &wrong, &[of_t1.whole()]);
    assert_eq!(server_y.commit("t1", &import).status, 202);
    let failed = server_y.checked("t1", &import).body;
    assert!(failed.contains(r#""reason":"checks""#), "{failed}");
    let again = sent.of(server_y.commit("t1", &import), 202, 2, "a failed one");
    assert_eq!(again.body, failed);

    // K10.
    for import in [import.as_str(), "40c8-1", OF_T1] {
        let reply = sent.of(server_y.commit("t2", import), 404, 1, "no import");
        let error = format!("no import {import}");
        assert_eq!(reply.body, envelope("not_found", &error));
    }

    // K5, and the same bill created again.
    for bill in &OF_BOTH {
        let tenant = bill.tenant;
        let body = bill.delivery("waited", 1_000_000);
        let first = put_old_import(&client, tenant, &body, "").await;
        let error = format!("VERSION_CONFLICT: import {first} has expired; create it again");
        for statements in [4, 1] {
            let reply = sent.of(server_y.commit(tenant, &first), 409, statements, "expired");
            assert_eq!(reply.body, envelope("conflict", &error));
        }
        let second = send(&server_y, tenant, &body, &[bill.whole()]);
        assert_eq!(second, first.replace("-1", "-2"));
        assert_eq!(server_y.commit(tenant, &second).status, 202);
        let ended = server_y.ended(tenant, &second);
        assert_eq!(ended.body, bill.published(&second));
    }

    // K6, twenty at once over two servers.
    for bill in &OF_BOTH {
        let (tenant, import) = (bill.tenant, bill.send(&server_y, "at-once"));
        std::thread::scope(|scope| {
            let servers = [&server_x, &server_y].into_iter().cycle().take(20);
            let commits: Vec<_> = servers
                .map(|server| scope.spawn(|| server.commit(tenant, &import)))
                .collect();
            for commit in commits {
                let reply = commit.join().expect("a commit");
                assert_eq!(reply.status, 202, "{}", reply.body);
            }
        });
        let ended = server_y.ended(tenant, &import);
        assert_eq!(ended.body, bill.published(&import));
        let steps = steps_of(&client, tenant, &import).await;
        assert_eq!(steps, "[(1,'committed'),(2,'validated')]");
    }

    // K7: somebody finds it due while the commit's insert is held back.
    let import = of_t1.send(&server_y, "overtaken");
    let of_t2_import = of_t2.send(&server_y, "overtaken");
    let step = format!("{import}/step/1");
    proxy.lay(&step, Fault::Delay);
    let reply = std::thread::scope(|scope| {
        let waits = scope.spawn(|| server_x.commit("t1", &import));
        proxy.wait_arrived(&step);
        claim_expired(&client, &tables(&database), "t1", &import);
        proxy.let_go(&step);
        waits.join().expect("X's commit")
    });
    let error = format!("VERSION_CONFLICT: import {import} has expired; create it again");
    assert_eq!(
        (reply.status, reply.body),
        (409, envelope("conflict", &error))
    );
    let steps = steps_of(&client, "t1", &import).await;
    assert_eq!(steps, "[(1,'expired')]");
    assert_eq!(server_x.commit("t2", &of_t2_import).status, 202);

    // K8.
    for (name, fault, status) in [
        ("answer-lost", Fault::LoseAnswer, 202),
        ("insert-lost", Fault::LoseInsert, 503),
    ] {
        let import = of_t1.send(&server_y, name);
        proxy.lay(&format!("{import}/step/1"), fault);
        let reply = server_x.commit("t1", &import);
        assert_eq!(reply.status, status, "{name}: {}", reply.body);
        rest();
        let again = server_x.commit("t1", &import);
        assert_eq!(again.status, 202, "{name}: {}", again.body);
        let ended = server_y.ended("t1", &import);
        assert_eq!(ended.body, of_t1.published(&import), "{name}");
        let steps = steps_of(&client, "t1", &import).await;
        assert_eq!(steps, "[(1,'committed'),(2,'validated')]", "{name}");
    }

    // K4, last, for it needs a newer manifest.
    let newer = server_y.register_manifest("t1", "gcp-main", 2);
    assert_eq!(newer.status, 201, "{}", newer.body);
    let stale = server_y.create("t1", &of_t1.delivery("stale", 1_000_000));
    let stale = import_of(&stale, 409);
    let reply = sent.of(server_y.commit("t1", &stale), 409, 1, "quarantined");
    let error = format!("VERSION_CONFLICT: import {stale} is quarantined");
    assert_eq!(reply.body, envelope("conflict", &error));

    sent.assert_sent(&client, database.name()).await;
}

/// Claims `expired` for `import`, as a request does that finds it due.
fn claim_expired(client: &ChClient, tables: &CatalogueTables, tenant: &str, import: &str) {
    let (identity, attempt) = import.split_once('-').expect("an import's ID");
    let row = StepRow {
        tenant_id: tenant.to_owned(),
        identity: identity.to_owned(),
        attempt: attempt.parse().expect("an attempt"),
        step_number: 1,
        outcome: "expired".to_owned(),
        failures: Vec::new(),
        happened_at: 1_794_819_600_000,
        claim_id: 1,
    };
    let claimed = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(claim::claim(client, tables, row))
    });
    claimed.expect("the step is claimed");
}

/// T11. X stands behind the proxy, Y does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_goes_on() {
    skip_unless_live!();
    let port_x = 31_078;
    let port_y = 31_079;
    let port_gone = 31_080;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_commit_it_goes_on"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let proxy = LossyProxy::before(clickhouse_address());
    let behind = || proxy.address.to_string();
    let server_y = spawn(port_y, &database);
    let mut sent = Statements::default();
    for bill in &OF_BOTH {
        server_y.with_source(bill.tenant);
    }
    let [of_t1, of_t2] = &OF_BOTH;

    // D12: stopped when the commit stands and its answer is not sent.
    let import = of_t1.send(&server_y, "stopped");
    let gone = spawn_at(port_gone, &database, &behind());
    let steps = "read cost_import_steps";
    // The attempts, the claim's first read, and its second.
    proxy.lay_after(steps, 2, Fault::HoldBack);
    let path = format!("{}/{import}/commit", costql::IMPORTS);
    let waits = costql::send(port_gone, "POST", &path, &[("x-scope-orgid", "t1")], "");
    proxy.wait_arrived(steps);
    drop((waits, gone));
    assert_eq!(steps_of(&client, "t1", &import).await, "[(1,'committed')]");
    let again = server_y.commit("t1", &import);
    let committed = view(Some(&import), "committed", 1_000_000, &[1], None);
    assert_eq!((again.status, again.body), (202, committed));
    let ended = server_y.ended("t1", &import);
    assert_eq!(ended.body, of_t1.published(&import));
    proxy.let_go(steps);

    // D13: stopped between the reads of two parts.
    for (bill, name, is_trial, is_created_again) in [
        (of_t1, "asked", false, false),
        (of_t2, "asked", false, false),
        (of_t1, "created-again", false, true),
        (of_t1, "trial", true, true),
    ] {
        let tenant = bill.tenant;
        let body = match is_trial {
            true => bill.validation(name, 2),
            false => bill.delivery(name, 2),
        };
        let import = send(&server_y, tenant, &body, &bill.by_twos());
        let gone = spawn_at(port_gone, &database, &behind());
        proxy.lay_after(DIGESTS, 1, Fault::HoldBack);
        assert_eq!(gone.commit(tenant, &import).status, 202);
        proxy.wait_arrived(DIGESTS);
        drop(gone);
        let next = match is_created_again {
            true => server_y.create(tenant, &body),
            false => server_y.import(tenant, &import),
        };
        let shown = |state| view(Some(&import), state, 2, &[1, 2, 3], None);
        assert_eq!(
            (next.status, next.body),
            (200, shown("committed")),
            "{name}"
        );
        let validated = with_sums(&shown("validated"), &bill.sums());
        let (ended, stands) = match is_trial {
            true => (server_y.checked(tenant, &import), validated),
            false => (
                server_y.ended(tenant, &import),
                published(&validated, SEQUENCE),
            ),
        };
        assert_eq!(ended.body, stands, "{name}");
        proxy.let_go(DIGESTS);
    }

    // Ten ask for it while it is checked.
    let server_x = spawn_at(port_x, &database, &behind());
    let import = of_t1.send(&server_y, "ten");
    proxy.lay_on_every(DIGESTS, Fault::Delay);
    assert_eq!(server_x.commit("t1", &import).status, 202);
    proxy.wait_arrived(DIGESTS);
    for _ in 0..10 {
        let shown = server_x.import("t1", &import);
        assert!(
            shown.body.contains(r#""state":"committed""#),
            "{}",
            shown.body
        );
    }
    proxy.let_go(DIGESTS);
    wait_for_publication(&client, "t1", &import).await;
    let shown = server_x.import("t1", &import);
    assert_eq!(shown.body, of_t1.published(&import));
    sent.of_check(&import, 4);
    sent.of_publication(&import, 7);

    // Three places for t1 and one for t2.
    let commit = |bill: &Bill, name: &str| {
        let import = bill.send(&server_y, name);
        let reply = server_x.commit(bill.tenant, &import);
        let committed = view(Some(&import), "committed", 1_000_000, &[1], None);
        assert_eq!((reply.status, reply.body), (202, committed), "{name}");
        import
    };
    let is_held_at = |checks: usize| {
        proxy.wait_arrived_times(DIGESTS, checks);
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(proxy.arrived(DIGESTS), checks);
    };
    let is_waiting = |bill: &Bill, import: &str| {
        let shown = server_x.import(bill.tenant, import).body;
        assert!(shown.contains(r#""state":"committed""#), "{shown}");
    };
    proxy.lay_on_every(DIGESTS, Fault::Delay);
    let five = [1, 2, 3, 4, 5].map(|i| commit(of_t1, &format!("five-{i}")));
    let one = commit(of_t2, "five-1");
    is_held_at(4);
    proxy.let_go(DIGESTS);
    // Three of t1's were being checked, and t2's. Nobody has asked again.
    for (tenant, import) in [
        ("t1", &five[0]),
        ("t1", &five[1]),
        ("t1", &five[2]),
        ("t2", &one),
    ] {
        wait_for_verdict(&client, tenant, import).await;
    }
    for import in &five[3..] {
        assert_eq!(steps_of(&client, "t1", import).await, "[(1,'committed')]");
    }
    for import in &five {
        let ended = server_x.ended("t1", import);
        assert_eq!(ended.body, of_t1.published(import));
    }
    assert_eq!(server_x.ended("t2", &one).body, of_t2.published(&one));

    // Four in all, whoever they are of.
    proxy.lay_on_every(DIGESTS, Fault::Delay);
    for i in 1..=3 {
        commit(of_t1, &format!("four-{i}"));
    }
    commit(of_t2, "four-1");
    is_held_at(4);
    let second = commit(of_t2, "four-2");
    is_waiting(of_t2, &second);
    is_held_at(4);
    proxy.let_go(DIGESTS);
    let ended = server_x.ended("t2", &second);
    assert_eq!(ended.body, of_t2.published(&second));

    // ClickHouse is away when the digests are read.
    let import = of_t1.send(&server_y, "away");
    proxy.lay_on_every(DIGESTS, Fault::LoseInsert);
    assert_eq!(server_x.commit("t1", &import).status, 202);
    proxy.wait_arrived(DIGESTS);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(steps_of(&client, "t1", &import).await, "[(1,'committed')]");
    proxy.lift(DIGESTS);
    is_waiting(of_t1, &import);
    let ended = server_x.ended("t1", &import);
    assert_eq!(ended.body, of_t1.published(&import));

    sent.assert_sent(&client, database.name()).await;
}
