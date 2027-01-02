//! The bills of the suites that ask what something costs (issue #1044), the
//! questions, and what each of two tenants is answered.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::TcpStream;
use std::time::{Duration, Instant};

use pulsus_clickhouse::ChClient;

use super::costql::{Reply, run, send, streamed, texts};

pub const DAY: i64 = 86_400;
/// 1 October, 1 November, 1 December 2026 and 1 January 2027, in Unix
/// seconds.
pub const OCTOBER: i64 = NOVEMBER - 31 * DAY;
pub const NOVEMBER: i64 = 1_793_491_200;
pub const DECEMBER: i64 = NOVEMBER + 30 * DAY;
pub const JANUARY: i64 = DECEMBER + 31 * DAY;
const TENTH: i64 = NOVEMBER + 9 * DAY;
const TWENTIETH: i64 = NOVEMBER + 19 * DAY;

pub const FIRST_QUERY: &str = "sum by (provider) (sum_over_time(costql:effective[30d]))";
pub const CHART: &str = "sum by (provider) (sum_over_time(costql:effective[1d]))";

// --- The bills ---

/// A line of a bill. Its amounts are decimal numbers.
pub struct Line {
    batch: u64,
    source_id: &'static str,
    charged: i64,
    account: &'static str,
    sub_account: &'static str,
    service: &'static str,
    region: Option<&'static str>,
    resource: Option<&'static str>,
    category: &'static str,
    currency: &'static str,
    billed: &'static str,
    effective: &'static str,
}

const GCP: &str = "gcp-main";
const AWS: &str = "aws-main";
const REVISION_1: u64 = 1;
const REVISION_2: u64 = 2;
const AWS_NOVEMBER: u64 = 3;
const AWS_DECEMBER: u64 = 4;
const NEVER_PUBLISHED: u64 = 5;
const OF_T2_ALONE: u64 = 6;

const OF_GCP: Line = Line {
    batch: REVISION_2,
    source_id: GCP,
    charged: TWENTIETH,
    account: "b1",
    sub_account: "proj-b",
    service: "Compute Engine",
    region: None,
    resource: Some("vm-2"),
    category: "Usage",
    currency: "GBP",
    billed: "240",
    effective: "240",
};
const CREDIT: Line = Line {
    resource: None,
    category: "Credit",
    billed: "-40",
    effective: "-40",
    ..OF_GCP
};
const ON_THE_TENTH: Line = Line {
    charged: TENTH,
    sub_account: "proj-a",
    region: Some("eu-west2"),
    resource: Some("vm-1"),
    billed: "100.006",
    effective: "80.006",
    ..OF_GCP
};
const OF_AWS: Line = Line {
    batch: AWS_NOVEMBER,
    source_id: AWS,
    charged: TWENTIETH + 10 * 3600 + 1800,
    account: "b2",
    sub_account: "111",
    service: "AmazonEC2",
    region: Some("eu-west-1"),
    resource: Some("i-1"),
    category: "Usage",
    currency: "USD",
    billed: "30.5",
    effective: "30.5",
};

/// The lines of GCP's newest revision.
const NEWEST_OF_GCP: [Line; 5] = [
    ON_THE_TENTH,
    Line {
        service: "Cloud Storage",
        resource: Some("bkt-1"),
        billed: "50.006",
        effective: "50.006",
        ..ON_THE_TENTH
    },
    OF_GCP,
    CREDIT,
    Line {
        charged: OCTOBER + 27 * DAY,
        billed: "-20",
        effective: "-20",
        ..CREDIT
    },
];

/// What both tenants have beside it.
const OTHERS: [Line; 6] = [
    Line {
        batch: REVISION_1,
        billed: "300",
        effective: "300",
        ..OF_GCP
    },
    OF_AWS,
    Line {
        charged: NOVEMBER,
        sub_account: "222",
        region: Some("ap-northeast-1"),
        resource: Some("i-2"),
        currency: "JPY",
        billed: "1234",
        effective: "1234",
        ..OF_AWS
    },
    Line {
        batch: AWS_DECEMBER,
        charged: DECEMBER,
        billed: "1",
        effective: "1",
        ..OF_AWS
    },
    Line {
        batch: NEVER_PUBLISHED,
        billed: "999",
        effective: "999",
        ..OF_GCP
    },
    // Another source's batch of the same ID as GCP's revision 2.
    Line {
        batch: REVISION_2,
        billed: "5000",
        effective: "5000",
        ..OF_AWS
    },
];

/// A charge of the bill that replaces GCP's for `t2`.
const ADDED: Line = Line {
    charged: TWENTIETH + DAY,
    billed: "1",
    effective: "1",
    ..OF_GCP
};

/// Where the bills are stored: a statement goes to one of `clients`, which
/// are one of each shard.
pub struct Ledger<'a> {
    pub database: &'a str,
    pub clients: &'a [&'a ChClient],
}

impl Ledger<'_> {
    /// Stores `line` with its amounts times `factor`.
    async fn store(&self, tenant: &str, ordinal: usize, line: &Line, factor: i64) {
        let text = |value: Option<&str>| match value {
            Some(value) => format!("'{value}'"),
            None => "NULL".to_owned(),
        };
        let amount = |amount: &str| format!("toDecimal128('{amount}', 12) * {factor}");
        let category = match line.service {
            "Cloud Storage" => "Storage",
            _ => "Compute",
        };
        let provider = match line.source_id {
            GCP => "GCP",
            _ => "AWS",
        };
        let sql = format!(
            "INSERT INTO {}.focus_rows_CostAndUsage (tenant_id, source_id, batch_id, row_ordinal, \
             ServiceProviderName, BillingAccountId, SubAccountId, RegionId, ServiceCategory, \
             ServiceName, ChargeCategory, ResourceId, BillingCurrency, BilledCost, EffectiveCost, \
             ChargePeriodStart, ChargePeriodEnd, BillingPeriodStart, BillingPeriodEnd) \
             SELECT '{tenant}', '{}', toUUID('{}'), {ordinal}, '{provider}', '{}', '{}', {}, \
             '{category}', '{}', '{}', {}, '{}', {}, {}, {}, {}, {NOVEMBER}, {DECEMBER}",
            self.database,
            line.source_id,
            batch(line.batch),
            line.account,
            line.sub_account,
            text(line.region),
            line.service,
            line.category,
            text(line.resource),
            line.currency,
            amount(line.billed),
            amount(line.effective),
            line.charged,
            line.charged + 3600,
        );
        let client = self.clients[ordinal % self.clients.len()];
        run(client, &sql).await;
    }

    /// Stores the publication of `batches` as the newest bill of `scope_key`.
    pub async fn publish(
        &self,
        tenant: &str,
        epoch: u64,
        source_id: &str,
        scope_key: u64,
        batches: &[String],
        [from, until]: [i64; 2],
    ) {
        let sql = format!(
            "INSERT INTO {}.cost_publications (tenant_id, epoch, source_id, dataset, scope, \
             scope_key, sequence, mapping_version, identity, attempt, batches, row_count, \
             charged_from, charged_until, billed_from, billed_until, arrived_at, published_at, \
             claim_id) SELECT '{tenant}', {epoch}, '{source_id}', 'CostAndUsage', \
             ['{scope_key}'], {scope_key}, [{epoch}], 1, 'i{epoch}', 1, \
             [{}], 1, {from}, {until}, {NOVEMBER}, {DECEMBER}, \
             toDateTime64({DECEMBER}, 3), toDateTime64({DECEMBER}, 3), {epoch}",
            self.database,
            batches
                .iter()
                .map(|batch| format!("toUUID('{batch}')"))
                .collect::<Vec<_>>()
                .join(", "),
        );
        run(self.clients[0], &sql).await;
    }

    async fn publish_november(&self, tenant: &str, epoch: u64, source_id: &str, number: u64) {
        let scope = if source_id == GCP { 1 } else { 2 };
        let dates = [OCTOBER + 27 * DAY, TWENTIETH + 2 * DAY];
        self.publish(tenant, epoch, source_id, scope, &[batch(number)], dates)
            .await;
    }

    /// Registers a source that is not sent by day.
    pub async fn register(&self, tenant: &str, source_id: &str, account: &str) {
        let registration = format!(
            r#"{{"source_id":"{source_id}","account_scope":["{account}"],"expected_coverage":{{"datasets":["CostAndUsage"],"within_hours":24}}}}"#
        );
        let manifest = r#"{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["revision"]}"#;
        for (table, version, content) in [
            ("cost_sources", "", registration.as_str()),
            ("cost_manifests", "1, ", manifest),
        ] {
            let sql = format!(
                "INSERT INTO {}.{table} SELECT '{tenant}', '{source_id}', {version}'s', \
                 '{content}', toDateTime64({DECEMBER}, 3), 1",
                self.database
            );
            run(self.clients[0], &sql).await;
        }
    }

    /// The bills of `t1`, and of `t2` with seven times their amounts.
    pub async fn fill(&self) {
        for (tenant, factor) in [("t1", 1), ("t2", 7)] {
            self.register(tenant, GCP, "b1").await;
            self.register(tenant, AWS, "b2").await;
            for (ordinal, line) in NEWEST_OF_GCP.iter().chain(&OTHERS).enumerate() {
                self.store(tenant, ordinal, line, factor).await;
            }
            self.publish_november(tenant, 1, GCP, REVISION_1).await;
            self.publish_november(tenant, 2, GCP, REVISION_2).await;
            self.publish_november(tenant, 3, AWS, AWS_NOVEMBER).await;
            let dates = [DECEMBER, DECEMBER + 3600];
            self.publish(tenant, 4, AWS, 3, &[batch(AWS_DECEMBER)], dates)
                .await;
        }
        for (ordinal, line) in NEWEST_OF_GCP.iter().enumerate() {
            let line = Line {
                batch: OF_T2_ALONE,
                ..*line
            };
            self.store("t2", ordinal, &line, 7).await;
        }
        let added = Line {
            batch: OF_T2_ALONE,
            ..ADDED
        };
        self.store("t2", NEWEST_OF_GCP.len(), &added, 1).await;
        self.publish_november("t2", 5, GCP, OF_T2_ALONE).await;
    }
}

/// The batch of this number.
pub fn batch(number: u64) -> String {
    format!("00000000-0000-4000-8000-{number:012x}")
}

// --- Asking ---

#[derive(Clone, Copy)]
pub enum Times {
    At(i64),
    /// Start, end and step.
    Chart(i64, i64, i64),
}

/// The path of `query` for `times`, in Unix seconds.
pub fn path(query: &str, times: Times) -> String {
    let query = encoded(query);
    match times {
        Times::At(time) => format!("/api/v1/query?query={query}&time={time}"),
        Times::Chart(start, end, step) => {
            format!("/api/v1/query_range?query={query}&start={start}&end={end}&step={step}")
        }
    }
}

pub fn encoded(text: &str) -> String {
    text.bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => {
                char::from(byte).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// What `path` answers `tenant`.
pub fn get(port: u16, tenant: &str, path: &str) -> Reply {
    streamed(getting(port, &[("x-scope-orgid", tenant)], path))
}

/// The same, with these headers.
pub fn get_with(port: u16, headers: &[(&str, &str)], path: &str) -> Reply {
    streamed(getting(port, headers, path))
}

fn getting(port: u16, headers: &[(&str, &str)], path: &str) -> TcpStream {
    send(port, "GET", path, headers, "")
}

/// What the parameters after `?` in `path` answer when they are posted.
pub fn post(port: u16, tenant: &str, path: &str) -> Reply {
    let (route, form) = path.split_once('?').expect("parameters");
    let headers = [
        ("x-scope-orgid", tenant),
        ("content-type", "application/x-www-form-urlencoded"),
    ];
    streamed(send(port, "POST", route, &headers, form))
}

/// How many statements each of these requests has sent: read until the log
/// has as many as is expected, for at most 20 s.
pub async fn assert_statements(client: &ChClient, requests: &[(String, usize)]) {
    let ids: Vec<String> = requests.iter().map(|(id, _)| format!("'{id}'")).collect();
    let sql = format!(
        "SELECT log_comment AS s FROM system.query_log WHERE type != 'QueryStart' \
         AND is_initial_query AND event_time > now() - 600 AND log_comment IN ({})",
        ids.join(", ")
    );
    let expected: BTreeMap<String, usize> = requests
        .iter()
        .filter(|(_, statements)| *statements > 0)
        .cloned()
        .collect();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        run(client, "SYSTEM FLUSH LOGS query_log").await;
        let mut sent = BTreeMap::new();
        for request in texts(client, &sql).await {
            *sent.entry(request).or_insert(0) += 1;
        }
        if sent == expected || Instant::now() > deadline {
            return assert_eq!(sent, expected);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The texts of the statements that the request `query_id` has sent, sorted,
/// with `db` for the database and `0` for each number, since times are among
/// them; they are in the log already.
pub async fn statements_of(client: &ChClient, database: &str, query_id: &str) -> Vec<String> {
    let sql = format!(
        "SELECT replaceRegexpAll(replaceAll(query, '{database}', 'db'), '[0-9]+', '0') AS s FROM system.query_log \
         WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{query_id}' \
         ORDER BY s"
    );
    texts(client, &sql).await
}

/// The rows that each statement of the request `query_id` has read, which are
/// to be `statements`, in the order in which they were sent.
pub async fn rows_read<const STATEMENTS: usize>(
    client: &ChClient,
    query_id: &str,
) -> [u64; STATEMENTS] {
    let sql = format!(
        "SELECT toString(read_rows) AS s FROM system.query_log WHERE type = 'QueryFinish' \
         AND is_initial_query AND log_comment = '{query_id}' \
         ORDER BY query_start_time_microseconds"
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        run(client, "SYSTEM FLUSH LOGS query_log").await;
        let rows = texts(client, &sql).await;
        let rows = rows.iter().map(|rows| rows.parse().expect("a number"));
        if let Ok(rows) = rows.collect::<Vec<u64>>().try_into() {
            return rows;
        }
        assert!(Instant::now() < deadline, "{query_id} is not in the log");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

// --- What is answered ---

/// A series: its labels as `name=value`, separated by `;`, its currency and
/// its points.
pub type Series<'a> = (&'a str, &'a str, Vec<(i64, &'a str)>);
pub type Expected = Series<'static>;

/// The sources of [`Ledger::fill`].
pub const OF_BOTH: &[&str] = &[AWS, GCP];

/// What an answer to `query` says beside its series when these sources, none
/// of them sent by day, are in scope.
pub fn said_of(source_ids: &[&str], query: &str) -> String {
    let warnings = source_ids.iter().map(|source_id| {
        format!("{source_id} does not state up to when it is complete; its costs can be missing")
    });
    let of_an_hour = source_ids.iter().filter(|_| query.contains("[1h]"));
    let by_day = of_an_hour.map(|source_id| {
        format!("{source_id} reports by day: a charge counts in the window that holds its start")
    });
    let warnings: Vec<String> = warnings.chain(by_day).collect();
    let warnings = match warnings.is_empty() {
        true => String::new(),
        false => format!(r#","warnings":{}"#, serde_json::json!(warnings)),
    };
    let sources: Vec<String> = source_ids
        .iter()
        .map(|source_id| {
            format!(r#"{{"source_id":"{source_id}","granularity":"day","from":null,"until":null}}"#)
        })
        .collect();
    format!(
        r#"{warnings},"cost":{{"attribution":"charge_start","complete_until":[{}]}}"#,
        sources.join(",")
    )
}

/// The body of an answer with these series of `basis`, and with what is said
/// beside them.
pub fn body(basis: &str, times: Times, series: &[Series<'_>], said: &str) -> String {
    let result = result_of(basis, times, series);
    format!(r#"{{"status":"success","data":{{{result}}}{said}}}"#)
}

/// The labels of a series as JSON.
pub fn metric(labels: &str, currency: &str, basis: &str) -> String {
    let fixed = [
        ("billing_currency", currency),
        ("cost_basis", basis),
        ("cost_kind", "money"),
        ("cost_origin", "provider"),
        ("currency", currency),
    ];
    let named = labels.split(';').filter_map(|label| label.split_once('='));
    let labels: BTreeMap<&str, &str> = named.chain(fixed).collect();
    serde_json::to_string(&labels).expect("JSON")
}

/// The `resultType` and the `result` of that body.
pub fn result_of(basis: &str, times: Times, series: &[Series<'_>]) -> String {
    let (kind, points_are) = match times {
        Times::At(_) => ("vector", "value"),
        Times::Chart(..) => ("matrix", "values"),
    };
    let series: Vec<String> = series
        .iter()
        .map(|(labels, currency, points)| {
            let labels = metric(labels, currency, basis);
            let points: Vec<String> = points
                .iter()
                .map(|(time, amount)| format!(r#"[{time},"{amount}"]"#))
                .collect();
            let points = match times {
                Times::At(_) => points.concat(),
                Times::Chart(..) => format!("[{}]", points.join(",")),
            };
            format!(r#"{{"metric":{labels},"{points_are}":{points}}}"#)
        })
        .collect();
    format!(r#""resultType":"{kind}","result":[{}]"#, series.join(","))
}

/// A query, and what `t1` and `t2` are answered.
pub struct Question {
    pub ctx: &'static str,
    pub query: String,
    pub basis: &'static str,
    pub times: Times,
    pub of_t1: Vec<Expected>,
    pub of_t2: Vec<Expected>,
}

pub fn questions() -> Vec<Question> {
    const AT: Times = Times::At(DECEMBER);
    let at = |labels, currency, amount| (labels, currency, vec![(DECEMBER, amount)]);
    let asked = |ctx, query: &str, times, of_t1, of_t2| Question {
        ctx,
        query: query.to_owned(),
        basis: "effective",
        times,
        of_t1,
        of_t2,
    };
    let days = |amount: &'static str, days: [i64; 3]| days.map(|day| (day, amount)).to_vec();
    let (gcp, aws) = ("provider=GCP", "provider=AWS");

    const SPACE: &str = "billing_account=b1;charge_category=Usage;cloud_service=Cloud Storage;provider=GCP;region=eu-west2;resource_id=bkt-1;service_category=Storage;sub_account=proj-a";
    const ENGINE: &str = "billing_account=b1;charge_category=Usage;cloud_service=Compute Engine;provider=GCP;region=eu-west2;resource_id=vm-1;service_category=Compute;sub_account=proj-a";
    const NO_REGION: &str = "billing_account=b1;charge_category=Usage;cloud_service=Compute Engine;provider=GCP;resource_id=vm-2;service_category=Compute;sub_account=proj-b";
    const OF_CREDIT: &str = "billing_account=b1;charge_category=Credit;cloud_service=Compute Engine;provider=GCP;service_category=Compute;sub_account=proj-b";
    const TOKYO: &str = "billing_account=b2;charge_category=Usage;cloud_service=AmazonEC2;provider=AWS;region=ap-northeast-1;resource_id=i-2;service_category=Compute;sub_account=222";
    const DUBLIN: &str = "billing_account=b2;charge_category=Usage;cloud_service=AmazonEC2;provider=AWS;region=eu-west-1;resource_id=i-1;service_category=Compute;sub_account=111";

    vec![
        asked(
            "November",
            FIRST_QUERY,
            AT,
            vec![
                at(gcp, "GBP", "330.01"),
                at(aws, "JPY", "1234"),
                at(aws, "USD", "30.50"),
            ],
            vec![
                at(gcp, "GBP", "2311.08"),
                at(aws, "JPY", "8638"),
                at(aws, "USD", "213.50"),
            ],
        ),
        Question {
            basis: "billed",
            ..asked(
                "the billed cost",
                "sum(sum_over_time(costql:billed[30d]))",
                AT,
                vec![
                    at("", "GBP", "350.01"),
                    at("", "JPY", "1234"),
                    at("", "USD", "30.50"),
                ],
                vec![
                    at("", "GBP", "2451.08"),
                    at("", "JPY", "8638"),
                    at("", "USD", "213.50"),
                ],
            )
        },
        asked(
            "November by day",
            CHART,
            Times::Chart(NOVEMBER + DAY, DECEMBER, DAY),
            vec![
                (
                    gcp,
                    "GBP",
                    vec![(TENTH + DAY, "130.01"), (TWENTIETH + DAY, "200.00")],
                ),
                (aws, "JPY", vec![(NOVEMBER + DAY, "1234")]),
                (aws, "USD", vec![(TWENTIETH + DAY, "30.50")]),
            ],
            vec![
                (
                    gcp,
                    "GBP",
                    vec![
                        (TENTH + DAY, "910.08"),
                        (TWENTIETH + DAY, "1400.00"),
                        (TWENTIETH + 2 * DAY, "1.00"),
                    ],
                ),
                (aws, "JPY", vec![(NOVEMBER + DAY, "8638")]),
                (aws, "USD", vec![(TWENTIETH + DAY, "213.50")]),
            ],
        ),
        asked(
            "A1, without a sum",
            "sum_over_time(costql:effective[30d])",
            AT,
            vec![
                at(OF_CREDIT, "GBP", "-40.00"),
                at(SPACE, "GBP", "50.01"),
                at(ENGINE, "GBP", "80.01"),
                at(NO_REGION, "GBP", "240.00"),
                at(TOKYO, "JPY", "1234"),
                at(DUBLIN, "USD", "30.50"),
            ],
            vec![
                at(OF_CREDIT, "GBP", "-280.00"),
                at(SPACE, "GBP", "350.04"),
                at(ENGINE, "GBP", "560.04"),
                at(NO_REGION, "GBP", "1681.00"),
                at(TOKYO, "JPY", "8638"),
                at(DUBLIN, "USD", "213.50"),
            ],
        ),
        asked(
            "A3, without some labels",
            "sum without (resource_id, charge_category, service_category, billing_account) \
             (sum_over_time(costql:effective[30d]))",
            AT,
            vec![
                at(
                    "cloud_service=Cloud Storage;provider=GCP;region=eu-west2;sub_account=proj-a",
                    "GBP",
                    "50.01",
                ),
                at(
                    "cloud_service=Compute Engine;provider=GCP;region=eu-west2;sub_account=proj-a",
                    "GBP",
                    "80.01",
                ),
                at(
                    "cloud_service=Compute Engine;provider=GCP;sub_account=proj-b",
                    "GBP",
                    "200.00",
                ),
                at(
                    "cloud_service=AmazonEC2;provider=AWS;region=ap-northeast-1;sub_account=222",
                    "JPY",
                    "1234",
                ),
                at(
                    "cloud_service=AmazonEC2;provider=AWS;region=eu-west-1;sub_account=111",
                    "USD",
                    "30.50",
                ),
            ],
            vec![
                at(
                    "cloud_service=Cloud Storage;provider=GCP;region=eu-west2;sub_account=proj-a",
                    "GBP",
                    "350.04",
                ),
                at(
                    "cloud_service=Compute Engine;provider=GCP;region=eu-west2;sub_account=proj-a",
                    "GBP",
                    "560.04",
                ),
                at(
                    "cloud_service=Compute Engine;provider=GCP;sub_account=proj-b",
                    "GBP",
                    "1401.00",
                ),
                at(
                    "cloud_service=AmazonEC2;provider=AWS;region=ap-northeast-1;sub_account=222",
                    "JPY",
                    "8638",
                ),
                at(
                    "cloud_service=AmazonEC2;provider=AWS;region=eu-west-1;sub_account=111",
                    "USD",
                    "213.50",
                ),
            ],
        ),
        asked(
            "A5, no region",
            "sum(sum_over_time(costql:effective{region=\"\"}[30d]))",
            AT,
            vec![at("", "GBP", "200.00")],
            vec![at("", "GBP", "1401.00")],
        ),
        asked(
            "A5, another region",
            "sum(sum_over_time(costql:effective{region!=\"eu-west2\"}[30d]))",
            AT,
            vec![
                at("", "GBP", "200.00"),
                at("", "JPY", "1234"),
                at("", "USD", "30.50"),
            ],
            vec![
                at("", "GBP", "1401.00"),
                at("", "JPY", "8638"),
                at("", "USD", "213.50"),
            ],
        ),
        asked(
            "A5, a pattern",
            "sum(sum_over_time(costql:effective{region=~\"eu.*\"}[30d]))",
            AT,
            vec![at("", "GBP", "130.01"), at("", "USD", "30.50")],
            vec![at("", "GBP", "910.08"), at("", "USD", "213.50")],
        ),
        asked(
            "A5, a pattern of a part",
            "sum(sum_over_time(costql:effective{region=~\"eu\"}[30d]))",
            AT,
            vec![],
            vec![],
        ),
        asked(
            "A5, not of a pattern",
            "sum(sum_over_time(costql:effective{region!~\"eu.*\"}[30d]))",
            AT,
            vec![at("", "GBP", "200.00"), at("", "JPY", "1234")],
            vec![at("", "GBP", "1401.00"), at("", "JPY", "8638")],
        ),
        asked(
            "A6, October",
            "sum(sum_over_time(costql:effective[31d] offset 30d))",
            AT,
            vec![at("", "GBP", "-20.00")],
            vec![at("", "GBP", "-140.00")],
        ),
        asked(
            "A7, one window",
            "sum(sum_over_time(costql:effective{provider=\"GCP\"}[30d] @ 1796083200))",
            Times::Chart(DECEMBER, DECEMBER + 2 * DAY, DAY),
            vec![(
                "",
                "GBP",
                days("330.01", [DECEMBER, DECEMBER + DAY, DECEMBER + 2 * DAY]),
            )],
            vec![(
                "",
                "GBP",
                days("2311.08", [DECEMBER, DECEMBER + DAY, DECEMBER + 2 * DAY]),
            )],
        ),
        asked(
            "A8, windows that overlap",
            "sum(sum_over_time(costql:effective{cloud_service=\"Cloud Storage\"}[7d]))",
            Times::Chart(NOVEMBER, DECEMBER, DAY),
            vec![(
                "",
                "GBP",
                (1..=7).map(|day| (TENTH + day * DAY, "50.01")).collect(),
            )],
            vec![(
                "",
                "GBP",
                (1..=7).map(|day| (TENTH + day * DAY, "350.04")).collect(),
            )],
        ),
        asked(
            "A9, windows with gaps",
            "sum(sum_over_time(costql:effective[1h]))",
            Times::Chart(NOVEMBER + 3600, DECEMBER, DAY),
            vec![
                (
                    "",
                    "GBP",
                    vec![(TENTH + 3600, "130.01"), (TWENTIETH + 3600, "200.00")],
                ),
                ("", "JPY", vec![(NOVEMBER + 3600, "1234")]),
            ],
            vec![
                (
                    "",
                    "GBP",
                    vec![
                        (TENTH + 3600, "910.08"),
                        (TWENTIETH + 3600, "1400.00"),
                        (TWENTIETH + DAY + 3600, "1.00"),
                    ],
                ),
                ("", "JPY", vec![(NOVEMBER + 3600, "8638")]),
            ],
        ),
        asked(
            "A10, half a bill",
            "sum(sum_over_time(costql:effective[10d]))",
            Times::At(TWENTIETH),
            vec![("", "GBP", vec![(TWENTIETH, "130.01")])],
            vec![("", "GBP", vec![(TWENTIETH, "910.08")])],
        ),
        asked(
            "A11, a day without charges",
            "sum(sum_over_time(costql:effective[1d]))",
            Times::At(NOVEMBER + 5 * DAY),
            vec![],
            vec![],
        ),
        asked(
            "A11, before 1970",
            "sum(sum_over_time(costql:effective[1d]))",
            Times::At(-DAY),
            vec![],
            vec![],
        ),
    ]
}
