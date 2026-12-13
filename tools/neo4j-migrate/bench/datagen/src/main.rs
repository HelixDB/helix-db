//! `neo4j-datagen`: deterministic, parallel generator of `neo4j-admin database
//! import full` CSVs for the Neo4j -> HelixDB migration benchmark.
//!
//! Output layout in `--out` (which must be empty or absent):
//! - `<stream>.header.csv`: the typed header of each stream,
//! - `<stream>-NNNNN.csv`: data, one file per chunk, chunks written in parallel,
//! - `import.args`: one `--nodes=` / `--relationships=` argument per line, file
//!   paths prefixed with `@DIR@/` for `import.sh` to rewrite to the container path.
//!
//! Contract: the bytes written are a pure function of (`--scale`, `--dims`,
//! `--seed`). Each chunk draws from its own ChaCha8 stream keyed by
//! (seed, stream, chunk), so the thread count never changes the output. Keys
//! are `p<i>`, `c<i>`, `t<i>`, `d<i>` for `i` in `0..count`; the live writer
//! picks existing entities from exactly these ranges.

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Instant,
};

use clap::Parser;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use rayon::prelude::*;

/// Flush a chunk's buffer to its file once it grows past this many bytes.
const FLUSH_AT: usize = 8 << 20;
/// Unix seconds bounds for generated datetimes: 2015-01-01 .. 2026-01-01.
const T0: i64 = 1_420_070_400;
const T1: i64 = 1_767_225_600;

// Field values below never contain ',' '"' or newlines unless written inside a
// quoted field, so unquoted CSV output stays valid.
const FIRST: &[&str] = &[
    "Ada",
    "Alan",
    "Grace",
    "Linus",
    "Barbara",
    "Edsger",
    "Frances",
    "Donald",
    "Margaret",
    "Ken",
    "Radia",
    "John",
    "Leslie",
    "Tim",
    "Hedy",
    "Dennis",
    "Katherine",
    "Niklaus",
    "Sophie",
    "Bjarne",
    "José",
    "Zoë",
    "Søren",
    "Ana",
    "Wei",
    "Priya",
    "Kwame",
    "Olga",
    "Yuki",
    "Mateo",
];
const LAST: &[&str] = &[
    "Lovelace",
    "Turing",
    "Hopper",
    "Torvalds",
    "Liskov",
    "Dijkstra",
    "Allen",
    "Knuth",
    "Hamilton",
    "Thompson",
    "Perlman",
    "McCarthy",
    "Lamport",
    "Berners",
    "Lamarr",
    "Ritchie",
    "Johnson",
    "Wirth",
    "Wilson",
    "Stroustrup",
    "Garcia",
    "Muller",
    "Nakamura",
    "Okafor",
    "Ivanova",
    "Chen",
    "Patel",
    "Silva",
    "Kowalski",
    "Haddad",
];
const INDUSTRIES: &[&str] = &[
    "software",
    "finance",
    "healthcare",
    "energy",
    "retail",
    "logistics",
    "media",
    "biotech",
    "manufacturing",
    "education",
];
const ROLES: &[&str] = &[
    "engineer",
    "manager",
    "analyst",
    "designer",
    "researcher",
    "director",
    "intern",
    "sales",
];
const COMPANY_SUFFIX: &[&str] = &["Inc", "Labs", "Group", "Systems", "Holdings", "AG"];
const UNICODE_WORDS: &[&str] = &["naïve", "café", "東京", "Ωmega", "résumé", "smörgåsbord"];

#[derive(Parser, Debug)]
#[command(about = "Generate neo4j-admin import CSVs for the migration benchmark")]
struct Args {
    /// Output directory (must be empty or absent).
    #[arg(long)]
    out: PathBuf,
    /// Number of Documents (and Persons); other counts are derived. At least 100.
    #[arg(long)]
    scale: u64,
    /// Embedding dimensions.
    #[arg(long, default_value_t = 1536)]
    dims: usize,
    /// RNG seed; same (scale, dims, seed) gives byte-identical output.
    #[arg(long, default_value_t = 42)]
    seed: u64,
}

/// Entity counts, all derived from the number of Documents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Counts {
    persons: u64,
    companies: u64,
    topics: u64,
    documents: u64,
}

impl Counts {
    fn from_scale(scale: u64) -> Self {
        Self {
            persons: scale,
            companies: (scale / 20).max(1),
            topics: (scale / 50).max(10),
            documents: scale,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Nodes,
    Relationships,
}

/// Writes the CSV line(s) for entity `i` into the buffer and returns how many.
type RowFn<'a> = Box<dyn Fn(&mut ChaCha8Rng, u64, &mut Vec<u8>) -> u64 + Sync + 'a>;

/// One CSV stream: a header plus rows produced per source entity.
struct Stream<'a> {
    name: &'static str,
    kind: Kind,
    header: &'static str,
    /// Number of source entities; a row fn may emit several lines per entity.
    entities: u64,
    row: RowFn<'a>,
}

#[derive(Debug, PartialEq, Eq)]
struct StreamReport {
    name: &'static str,
    kind: Kind,
    lines: u64,
    bytes: u64,
    chunks: u64,
}

/// Static generation context shared (read-only) by every row fn.
struct Gen {
    counts: Counts,
    dims: usize,
    vocab: Vec<String>,
}

impl Gen {
    fn new(counts: Counts, dims: usize, seed: u64) -> Self {
        const SYLLABLES: &[&str] = &[
            "ka", "lo", "mi", "ne", "ru", "sa", "to", "vi", "ze", "po", "an", "el", "or", "um",
            "is", "ba", "de", "fu", "gi", "ho", "ju", "qu", "ty", "wa",
        ];
        let mut rng = ChaCha8Rng::from_seed(chunk_seed(seed, u64::MAX, 0));
        let vocab = (0..2048)
            .map(|_| {
                (0..rng.random_range(2..=4))
                    .map(|_| SYLLABLES[rng.random_range(0..SYLLABLES.len())])
                    .collect()
            })
            .collect();
        Self {
            counts,
            dims,
            vocab,
        }
    }

    fn word(&self, rng: &mut ChaCha8Rng) -> &str {
        &self.vocab[rng.random_range(0..self.vocab.len())]
    }

    fn streams(&self) -> Vec<Stream<'_>> {
        let c = self.counts;
        vec![
            Stream {
                name: "persons",
                kind: Kind::Nodes,
                header: "pid:ID(Person-ID),:LABEL,name,email,age:int,joined:datetime,active:boolean,nicknames:string[]",
                entities: c.persons,
                row: Box::new(move |rng, i, buf| {
                    let first = FIRST[rng.random_range(0..FIRST.len())];
                    let last = LAST[rng.random_range(0..LAST.len())];
                    buf.push(b'p');
                    push_int(buf, i);
                    buf.extend_from_slice(if rng.random_bool(0.2) {
                        b",Person;Employee,"
                    } else {
                        b",Person,"
                    });
                    buf.extend_from_slice(first.as_bytes());
                    buf.push(b' ');
                    buf.extend_from_slice(last.as_bytes());
                    buf.push(b',');
                    buf.extend(last.bytes().map(|b| b.to_ascii_lowercase()));
                    buf.push(b'.');
                    push_int(buf, i);
                    buf.extend_from_slice(b"@example.com,");
                    if !rng.random_bool(0.1) {
                        push_int(buf, rng.random_range(18u64..80));
                    }
                    buf.push(b',');
                    push_datetime(buf, rng.random_range(T0..T1));
                    buf.extend_from_slice(if rng.random_bool(0.7) { b",true," } else { b",false," });
                    if !rng.random_bool(0.3) {
                        for k in 0..rng.random_range(1..=3) {
                            if k > 0 {
                                buf.push(b';');
                            }
                            buf.extend_from_slice(self.word(rng).as_bytes());
                        }
                    }
                    buf.push(b'\n');
                    1
                }),
            },
            Stream {
                name: "companies",
                kind: Kind::Nodes,
                header: "cid:ID(Company-ID),:LABEL,name,industry,founded:date,revenue:double",
                entities: c.companies,
                row: Box::new(move |rng, i, buf| {
                    buf.push(b'c');
                    push_int(buf, i);
                    buf.extend_from_slice(b",Company,");
                    buf.extend_from_slice(self.word(rng).as_bytes());
                    buf.push(b' ');
                    buf.extend_from_slice(
                        COMPANY_SUFFIX[rng.random_range(0..COMPANY_SUFFIX.len())].as_bytes(),
                    );
                    buf.push(b',');
                    buf.extend_from_slice(INDUSTRIES[rng.random_range(0..INDUSTRIES.len())].as_bytes());
                    buf.push(b',');
                    // 1900-01-01 .. 2024-12-31 as days since the epoch.
                    let (y, m, d) = civil_from_days(rng.random_range(-25_567..20_088));
                    write!(buf, "{y:04}-{m:02}-{d:02},").expect("Vec write is infallible");
                    if !rng.random_bool(0.1) {
                        buf.extend_from_slice(
                            ryu::Buffer::new().format_finite(rng.random_range(1e5..1e10f64)).as_bytes(),
                        );
                    }
                    buf.push(b'\n');
                    1
                }),
            },
            Stream {
                name: "topics",
                kind: Kind::Nodes,
                header: "tid:ID(Topic-ID),:LABEL,name",
                entities: c.topics,
                row: Box::new(move |rng, i, buf| {
                    buf.push(b't');
                    push_int(buf, i);
                    buf.extend_from_slice(b",Topic,");
                    buf.extend_from_slice(self.vocab[i as usize % self.vocab.len()].as_bytes());
                    buf.push(b' ');
                    buf.extend_from_slice(self.word(rng).as_bytes());
                    buf.push(b'\n');
                    1
                }),
            },
            Stream {
                name: "documents",
                kind: Kind::Nodes,
                header: "did:ID(Document-ID),:LABEL,title,body,created_at:datetime,tags:string[],score:double,embedding:float[]",
                entities: c.documents,
                row: Box::new(move |rng, i, buf| {
                    buf.push(b'd');
                    push_int(buf, i);
                    // Title and body are quoted; 5% of titles carry escaped quotes and non-ASCII.
                    buf.extend_from_slice(b",Document,\"");
                    for k in 0..rng.random_range(3..=8) {
                        if k > 0 {
                            buf.push(b' ');
                        }
                        buf.extend_from_slice(self.word(rng).as_bytes());
                    }
                    if rng.random_bool(0.05) {
                        buf.extend_from_slice(b", the \"\"");
                        buf.extend_from_slice(
                            UNICODE_WORDS[rng.random_range(0..UNICODE_WORDS.len())].as_bytes(),
                        );
                        buf.extend_from_slice(b"\"\" edition");
                    }
                    buf.extend_from_slice(b"\",\"");
                    let body_start = buf.len();
                    while buf.len() - body_start < 400 {
                        if buf.len() > body_start {
                            buf.push(b' ');
                        }
                        buf.extend_from_slice(self.word(rng).as_bytes());
                        if rng.random_bool(0.125) {
                            buf.push(b',');
                        }
                    }
                    buf.extend_from_slice(b"\",");
                    push_datetime(buf, rng.random_range(T0..T1));
                    buf.push(b',');
                    if !rng.random_bool(0.15) {
                        for k in 0..rng.random_range(1..=5) {
                            if k > 0 {
                                buf.push(b';');
                            }
                            // Tags come from a small (64 word) slice of the vocabulary.
                            buf.extend_from_slice(self.vocab[rng.random_range(0..64)].as_bytes());
                        }
                    }
                    buf.push(b',');
                    if !rng.random_bool(0.05) {
                        buf.extend_from_slice(
                            ryu::Buffer::new().format_finite(rng.random::<f64>()).as_bytes(),
                        );
                    }
                    buf.push(b',');
                    let v: Vec<f32> = (0..self.dims).map(|_| rng.random_range(-1.0f32..1.0)).collect();
                    let inv_norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().recip();
                    let mut fmt = ryu::Buffer::new();
                    for (k, x) in v.iter().enumerate() {
                        if k > 0 {
                            buf.push(b';');
                        }
                        buf.extend_from_slice(fmt.format_finite(x * inv_norm).as_bytes());
                    }
                    buf.push(b'\n');
                    1
                }),
            },
            Stream {
                name: "works_at",
                kind: Kind::Relationships,
                header: ":START_ID(Person-ID),:END_ID(Company-ID),:TYPE,since:int,role",
                entities: c.persons,
                row: Box::new(move |rng, i, buf| {
                    buf.push(b'p');
                    push_int(buf, i);
                    buf.extend_from_slice(b",c");
                    push_int(buf, rng.random_range(0..c.companies));
                    buf.extend_from_slice(b",WORKS_AT,");
                    push_int(buf, rng.random_range(1990u64..2026));
                    buf.push(b',');
                    buf.extend_from_slice(ROLES[rng.random_range(0..ROLES.len())].as_bytes());
                    buf.push(b'\n');
                    1
                }),
            },
            Stream {
                name: "knows",
                kind: Kind::Relationships,
                header: ":START_ID(Person-ID),:END_ID(Person-ID),:TYPE,since:int",
                entities: c.persons,
                row: Box::new(move |rng, i, buf| {
                    let targets: [u64; 5] = pick_distinct(rng, c.persons, Some(i));
                    for t in targets {
                        buf.push(b'p');
                        push_int(buf, i);
                        buf.extend_from_slice(b",p");
                        push_int(buf, t);
                        buf.extend_from_slice(b",KNOWS,");
                        push_int(buf, rng.random_range(1990u64..2026));
                        buf.push(b'\n');
                    }
                    5
                }),
            },
            Stream {
                name: "authored",
                kind: Kind::Relationships,
                header: ":START_ID(Person-ID),:END_ID(Document-ID),:TYPE,at:datetime",
                entities: c.documents,
                row: Box::new(move |rng, i, buf| {
                    buf.push(b'p');
                    push_int(buf, rng.random_range(0..c.persons));
                    buf.extend_from_slice(b",d");
                    push_int(buf, i);
                    buf.extend_from_slice(b",AUTHORED,");
                    push_datetime(buf, rng.random_range(T0..T1));
                    buf.push(b'\n');
                    1
                }),
            },
            Stream {
                name: "mentions",
                kind: Kind::Relationships,
                header: ":START_ID(Document-ID),:END_ID(Topic-ID),:TYPE,weight:double",
                entities: c.documents,
                row: Box::new(move |rng, i, buf| {
                    let topics: [u64; 3] = pick_distinct(rng, c.topics, None);
                    let mut fmt = ryu::Buffer::new();
                    for t in topics {
                        buf.push(b'd');
                        push_int(buf, i);
                        buf.extend_from_slice(b",t");
                        push_int(buf, t);
                        buf.extend_from_slice(b",MENTIONS,");
                        buf.extend_from_slice(fmt.format_finite(rng.random::<f64>()).as_bytes());
                        buf.push(b'\n');
                    }
                    3
                }),
            },
            Stream {
                name: "cites",
                kind: Kind::Relationships,
                header: ":START_ID(Document-ID),:END_ID(Document-ID),:TYPE",
                entities: c.documents,
                row: Box::new(move |rng, i, buf| {
                    let cited: [u64; 2] = pick_distinct(rng, c.documents, Some(i));
                    for t in cited {
                        buf.push(b'd');
                        push_int(buf, i);
                        buf.extend_from_slice(b",d");
                        push_int(buf, t);
                        buf.extend_from_slice(b",CITES\n");
                    }
                    2
                }),
            },
        ]
    }
}

fn push_int(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
}

/// Formats unix seconds as an ISO-8601 UTC datetime (`YYYY-MM-DDTHH:MM:SSZ`).
fn push_datetime(buf: &mut Vec<u8>, unix: i64) {
    let (y, m, d) = civil_from_days(unix.div_euclid(86_400));
    let s = unix.rem_euclid(86_400);
    write!(
        buf,
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        s / 3600,
        s % 3600 / 60,
        s % 60
    )
    .expect("Vec write is infallible");
}

/// Days since 1970-01-01 to a proleptic Gregorian (year, month, day)
/// (Howard Hinnant's `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

/// Picks `K` distinct values in `0..n`, never `exclude`.
fn pick_distinct<const K: usize>(rng: &mut ChaCha8Rng, n: u64, exclude: Option<u64>) -> [u64; K] {
    assert!(n > K as u64, "need more than {K} candidates, have {n}");
    let mut out = [0; K];
    let mut filled = 0;
    while filled < K {
        let t = rng.random_range(0..n);
        if Some(t) != exclude && !out[..filled].contains(&t) {
            out[filled] = t;
            filled += 1;
        }
    }
    out
}

fn chunk_seed(seed: u64, stream: u64, chunk: u64) -> [u8; 32] {
    let mut s = [0u8; 32];
    s[..8].copy_from_slice(&seed.to_le_bytes());
    s[8..16].copy_from_slice(&stream.to_le_bytes());
    s[16..24].copy_from_slice(&chunk.to_le_bytes());
    s
}

/// Writes one stream's header and its chunk files in parallel.
fn write_stream(out: &Path, seed: u64, id: u64, s: &Stream) -> io::Result<StreamReport> {
    fs::write(
        out.join(format!("{}.header.csv", s.name)),
        format!("{}\n", s.header),
    )?;
    // ~256 chunks per stream keeps 64 cores busy; the bounds keep files sane.
    let chunk_rows = (s.entities / 256).clamp(500, 20_000);
    let chunks = s.entities.div_ceil(chunk_rows);
    let (lines, bytes) = (0..chunks)
        .into_par_iter()
        .map(|c| -> io::Result<(u64, u64)> {
            let mut rng = ChaCha8Rng::from_seed(chunk_seed(seed, id, c));
            let mut file = fs::File::create(out.join(format!("{}-{c:05}.csv", s.name)))?;
            let mut buf = Vec::with_capacity(FLUSH_AT + (1 << 20));
            let (mut lines, mut bytes) = (0, 0);
            for i in c * chunk_rows..((c + 1) * chunk_rows).min(s.entities) {
                lines += (s.row)(&mut rng, i, &mut buf);
                if buf.len() >= FLUSH_AT {
                    file.write_all(&buf)?;
                    bytes += buf.len() as u64;
                    buf.clear();
                }
            }
            file.write_all(&buf)?;
            Ok((lines, bytes + buf.len() as u64))
        })
        .try_reduce(|| (0, 0), |a, b| Ok((a.0 + b.0, a.1 + b.1)))?;
    Ok(StreamReport {
        name: s.name,
        kind: s.kind,
        lines,
        bytes,
        chunks,
    })
}

/// Generates the whole dataset into `out` and writes `import.args`.
fn generate(out: &Path, counts: Counts, dims: usize, seed: u64) -> io::Result<Vec<StreamReport>> {
    let g = Gen::new(counts, dims, seed);
    let reports = g
        .streams()
        .par_iter()
        .enumerate()
        .map(|(id, s)| write_stream(out, seed, id as u64, s))
        .collect::<io::Result<Vec<_>>>()?;
    let args: String = reports
        .iter()
        .map(|r| {
            let flag = match r.kind {
                Kind::Nodes => "--nodes",
                Kind::Relationships => "--relationships",
            };
            let files: Vec<String> = std::iter::once(format!("@DIR@/{}.header.csv", r.name))
                .chain((0..r.chunks).map(|c| format!("@DIR@/{}-{c:05}.csv", r.name)))
                .collect();
            format!("{flag}={}\n", files.join(","))
        })
        .collect();
    fs::write(out.join("import.args"), args)?;
    Ok(reports)
}

fn main() -> io::Result<()> {
    let args = Args::parse();
    assert!(args.scale >= 100, "--scale must be at least 100");
    assert!(args.dims > 0, "--dims must be positive");
    fs::create_dir_all(&args.out)?;
    assert!(
        fs::read_dir(&args.out)?.next().is_none(),
        "--out {} must be empty",
        args.out.display()
    );
    let counts = Counts::from_scale(args.scale);
    let started = Instant::now();
    let reports = generate(&args.out, counts, args.dims, args.seed)?;
    let secs = started.elapsed().as_secs_f64();

    println!(
        "{:<10} {:<13} {:>12} {:>7} {:>14}",
        "stream", "kind", "rows", "files", "bytes"
    );
    for r in &reports {
        println!(
            "{:<10} {:<13} {:>12} {:>7} {:>14}",
            r.name,
            format!("{:?}", r.kind),
            r.lines,
            r.chunks,
            r.bytes
        );
    }
    let total = |k: Kind| {
        reports
            .iter()
            .filter(|r| r.kind == k)
            .map(|r| r.lines)
            .sum::<u64>()
    };
    let bytes: u64 = reports.iter().map(|r| r.bytes).sum();
    println!("counts: {counts:?}");
    println!(
        "nodes={} relationships={} bytes={bytes} ({:.2} GiB) elapsed={secs:.2}s ({:.0} MiB/s)",
        total(Kind::Nodes),
        total(Kind::Relationships),
        bytes as f64 / f64::from(1u32 << 30),
        bytes as f64 / f64::from(1u32 << 20) / secs,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("neo4j-datagen-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Reads every file in `dir` (sorted) into one map for byte comparison.
    fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
        let mut files: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().into_string().unwrap(),
                    fs::read(e.path()).unwrap(),
                )
            })
            .collect();
        files.sort();
        files
    }

    /// Splits one CSV line into fields, honouring `"` quoting with `""` escapes.
    fn fields(line: &str) -> Vec<String> {
        let mut out = vec![String::new()];
        let (mut quoted, mut chars) = (false, line.chars().peekable());
        while let Some(ch) = chars.next() {
            match (ch, quoted) {
                ('"', true) if chars.peek() == Some(&'"') => {
                    chars.next();
                    out.last_mut().unwrap().push('"');
                }
                ('"', _) => quoted = !quoted,
                (',', false) => out.push(String::new()),
                (c, _) => out.last_mut().unwrap().push(c),
            }
        }
        out
    }

    #[test]
    fn counts_derive_from_scale() {
        assert_eq!(
            Counts::from_scale(20_000),
            Counts {
                persons: 20_000,
                companies: 1_000,
                topics: 400,
                documents: 20_000
            }
        );
        assert_eq!(Counts::from_scale(100).topics, 10);
    }

    #[test]
    fn civil_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(19_723), (2024, 1, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(-25_567), (1900, 1, 1));
        let mut buf = Vec::new();
        push_datetime(&mut buf, 1_709_210_096);
        assert_eq!(buf, b"2024-02-29T12:34:56Z");
    }

    #[test]
    fn pick_distinct_excludes_and_dedups() {
        let mut rng = ChaCha8Rng::seed_from_u64(1);
        for _ in 0..1000 {
            let p: [u64; 5] = pick_distinct(&mut rng, 6, Some(3));
            assert!(!p.contains(&3));
            let mut s = p.to_vec();
            s.sort();
            s.dedup();
            assert_eq!(s.len(), 5);
        }
    }

    #[test]
    #[should_panic(expected = "need more than")]
    fn pick_distinct_rejects_too_few_candidates() {
        let _: [u64; 3] = pick_distinct(&mut ChaCha8Rng::seed_from_u64(1), 3, None);
    }

    #[test]
    fn output_is_deterministic_well_formed_and_matches_manifest() {
        let (a, b) = (tempdir("a"), tempdir("b"));
        let counts = Counts::from_scale(1_200);
        let ra = generate(&a, counts, 8, 7).unwrap();
        let rb = generate(&b, counts, 8, 7).unwrap();
        assert_eq!(ra, rb);
        assert_eq!(snapshot(&a), snapshot(&b));

        let expect_lines = [
            ("persons", 1_200),
            ("companies", 60),
            ("topics", 24),
            ("documents", 1_200),
            ("works_at", 1_200),
            ("knows", 6_000),
            ("authored", 1_200),
            ("mentions", 3_600),
            ("cites", 2_400),
        ];
        let manifest = fs::read_to_string(a.join("import.args")).unwrap();
        for ((name, lines), r) in expect_lines.iter().zip(&ra) {
            assert_eq!((r.name, r.lines), (*name, *lines));
            let header = fs::read_to_string(a.join(format!("{name}.header.csv"))).unwrap();
            let columns = fields(header.trim_end()).len();
            let mut seen = 0;
            for c in 0..r.chunks {
                let data = fs::read_to_string(a.join(format!("{name}-{c:05}.csv"))).unwrap();
                for line in data.lines() {
                    assert_eq!(fields(line).len(), columns, "{name}: {line}");
                    seen += 1;
                }
                assert!(manifest.contains(&format!("@DIR@/{name}-{c:05}.csv")));
            }
            assert_eq!(seen, *lines);
            assert!(manifest.contains(&format!("@DIR@/{name}.header.csv,")));
        }

        // Spot-check a document: quoted fields round-trip, embedding is unit length.
        let docs = fs::read_to_string(a.join("documents-00000.csv")).unwrap();
        let doc = fields(docs.lines().next().unwrap());
        assert_eq!(doc[0], "d0");
        assert!(doc[3].chars().count() >= 400);
        let emb: Vec<f32> = doc[7].split(';').map(|x| x.parse().unwrap()).collect();
        assert_eq!(emb.len(), 8);
        let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-5, "norm {norm}");

        // A different seed changes the data.
        let c = tempdir("c");
        generate(&c, counts, 8, 8).unwrap();
        assert_ne!(snapshot(&a), snapshot(&c));
        for d in [a, b, c] {
            fs::remove_dir_all(d).unwrap();
        }
    }

    #[test]
    fn optional_properties_are_sometimes_absent() {
        let dir = tempdir("opt");
        generate(&dir, Counts::from_scale(2_000), 4, 1).unwrap();
        let persons = fs::read_to_string(dir.join("persons-00000.csv")).unwrap();
        let rows: Vec<Vec<String>> = persons.lines().map(fields).collect();
        let frac = |col: usize| {
            rows.iter().filter(|r| r[col].is_empty()).count() as f64 / rows.len() as f64
        };
        assert!((0.05..0.15).contains(&frac(4)), "age absent {}", frac(4));
        assert!(
            (0.22..0.38).contains(&frac(7)),
            "nicknames absent {}",
            frac(7)
        );
        let employees = rows.iter().filter(|r| r[1] == "Person;Employee").count() as f64;
        assert!((0.12..0.28).contains(&(employees / rows.len() as f64)));
        fs::remove_dir_all(dir).unwrap();
    }
}
