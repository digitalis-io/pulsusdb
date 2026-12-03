use std::collections::HashMap;

struct R<'a> { b: &'a [u8], p: usize }
impl<'a> R<'a> {
    fn u8(&mut self) -> u8 { let v = self.b[self.p]; self.p += 1; v }
    fn u16(&mut self) -> u16 { let v = u16::from_le_bytes(self.b[self.p..self.p + 2].try_into().unwrap()); self.p += 2; v }
    fn u32(&mut self) -> u32 { let v = u32::from_le_bytes(self.b[self.p..self.p + 4].try_into().unwrap()); self.p += 4; v }
    fn f64(&mut self) -> f64 { let v = f64::from_le_bytes(self.b[self.p..self.p + 8].try_into().unwrap()); self.p += 8; v }
    fn var(&mut self) -> usize { let mut v = 0usize; let mut s = 0; loop { let x = self.u8(); v |= ((x & 0x7f) as usize) << s; if x < 0x80 { return v; } s += 7; } }
    fn s(&mut self) -> String { let n = self.var(); let v = String::from_utf8(self.b[self.p..self.p + n].to_vec()).unwrap(); self.p += n; v }
    fn labels(&mut self) -> Vec<(String, String)> { let n = self.var(); (0..n).map(|_| (self.s(), self.s())).collect() }
    fn open(&mut self) -> Vec<(String, u32)> { let n = self.var(); (0..n).map(|_| (self.s(), self.u32())).collect() }
    fn nf64(&mut self) -> f64 { if self.u8() == 1 { f64::NAN } else { self.f64() } }
    fn done(&self) -> bool { self.p >= self.b.len() }
}
#[derive(Clone)]
struct Row { part: u8, gid: Vec<(String, String)>, gi: u32, agg: f64 }

fn cost_rows(b: &[u8], with_part: bool) -> Vec<Row> {
    let mut r = R { b, p: 0 }; let mut out = Vec::new();
    while !r.done() {
        let part = if with_part { r.u8() } else { 0 };
        let _leaf = r.u16(); let gid = r.labels(); let gi = r.u32(); let agg = r.nf64(); let _open = r.open();
        out.push(Row { part, gid, gi, agg });
    }
    out
}
fn metric_rows(b: &[u8]) -> Vec<Row> {
    let mut r = R { b, p: 0 }; let mut out = Vec::new();
    while !r.done() { let gid = r.labels(); let gi = r.u32(); let agg = r.nf64(); out.push(Row { part: 1, gid, gi, agg }); }
    out
}
fn join_rows(b: &[u8]) -> Vec<Row> {
    let mut r = R { b, p: 0 }; let mut out = Vec::new();
    while !r.done() { let gid = r.labels(); let gi = r.u32(); let agg = r.nf64(); let _open = r.open(); out.push(Row { part: 0, gid, gi, agg }); }
    out
}
fn matched(cost: &[Row], metric: &[Row]) -> usize {
    let mut m: HashMap<(Vec<(String, String)>, u32), f64> = HashMap::new();
    for x in metric { m.insert((x.gid.clone(), x.gi), x.agg); }
    let mut n = 0;
    for c in cost {
        let key: Vec<(String, String)> = c.gid.iter().filter(|(k, _)| k != "BillingCurrency" && k != "cost_source").cloned().collect();
        if let Some(v) = m.get(&(key, c.gi)) { std::hint::black_box(c.agg / v); n += 1; }
    }
    n
}

/// pclient <endpoint> <db> <settings k=v,...> <tag> <rounds> <form>=<sql file>[+<sql file>]... : PulsusDB's side of
/// each form, as its client library does it. Every statement is sent with the vendored ClickHouse client
/// (LZ4-compressed answers, as PulsusDB's client asks), under query id <tag>-<form>-r<round>-s<n>; the
/// answer is read as RowBinary, decoded and, for the forms that return two parts, matched. Three
/// unrecorded rounds first, the forms' order rotated each round. The CPU of each request (decode and
/// match included) is this thread's on-CPU time from /proc/thread-self/schedstat, in nanoseconds; prints per
/// form the 25th percentile, the median and the 75th percentile in microseconds.
fn oncpu() -> u64 { std::fs::read_to_string("/proc/thread-self/schedstat").unwrap().split_whitespace().next().unwrap().parse().unwrap() }
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let mut client = clickhouse::Client::default().with_url(&a[1]).with_database(&a[2]);
    for kv in a[3].split(',').filter(|x| !x.is_empty()) { let (k, v) = kv.split_once('=').unwrap(); client = client.with_option(k, v); }
    let tag = a[4].clone(); let rounds: i32 = a[5].parse().unwrap();
    let forms: Vec<(String, Vec<String>)> = a[6..].iter().map(|f| { let (n, fs) = f.split_once('=').unwrap();
        (n.to_string(), fs.split('+').map(|p| std::fs::read_to_string(p).unwrap()).collect()) }).collect();
    let mut cpu: Vec<Vec<u64>> = vec![Vec::new(); forms.len()];
    for r in -3..rounds {
        for j in 0..forms.len() {
            let k = (j + (r + 3) as usize) % forms.len(); let (name, sqls) = &forms[k];
            let t0 = oncpu(); let mut bodies = Vec::new();
            for (i, s) in sqls.iter().enumerate() {
                let qid = if r < 0 { format!("{tag}-warm-{name}-r{}-s{}", r + 3, i + 1) } else { format!("{tag}-{name}-r{r}-s{}", i + 1) };
                let mut cur = client.query(s).with_option("query_id", qid).fetch_bytes("RowBinary").unwrap();
                let mut buf = Vec::new();
                while let Some(chunk) = cur.next().await.unwrap() { buf.extend_from_slice(&chunk); }
                bodies.push(buf);
            }
            let n = match name.as_str() {
                "several" => { let c = cost_rows(&bodies[0], false); let m = metric_rows(&bodies[1]); matched(&c, &m) }
                "union" => { let all = cost_rows(&bodies[0], true); let (c, m): (Vec<Row>, Vec<Row>) = all.into_iter().partition(|r| r.part == 0); matched(&c, &m) }
                _ => join_rows(&bodies[0]).len(),
            };
            std::hint::black_box(n);
            if r >= 0 { cpu[k].push(oncpu() - t0); }
        }
    }
    for (k, (name, sqls)) in forms.iter().enumerate() {
        let mut v = cpu[k].clone(); v.sort(); let q = |p: f64| v[((v.len() - 1) as f64 * p).round() as usize] / 1000;
        let sql_bytes: usize = sqls.iter().map(|s| s.len()).sum();
        println!("{name} rounds={} pulsusdb_cpu_us p25={} median={} p75={} statement_bytes={sql_bytes}", v.len(), q(0.25), q(0.5), q(0.75));
    }
}
