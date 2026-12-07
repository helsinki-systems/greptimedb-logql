//! Log patterns for Drilldown's Patterns tab.
//!
//! Loki's pattern ingester clusters lines with Drain as they are pushed. Without an ingester,
//! [`query`] clusters the newest [`SAMPLE`] lines per request instead, so counts describe that
//! sample. The clustering follows the Drain paper (He et al., "Drain: An Online Log Parsing
//! Approach with Fixed Depth Tree", ICWS 2017); the tree search, similarity and template merging
//! are adapted from github.com/faceair/drain (MIT, see `THIRD_PARTY_NOTICES`). Tokenization, the
//! limits and an LRU cap on clusters are chosen to give Loki's results. Unlike Loki it
//! - tokenizes every line by punctuation (Loki uses logfmt/JSON tokenizers for such streams);
//! - only merges lines with the same spacing and punctuation, and renders tokens containing `<`
//!   as `<_>`. Then wildcards stand for words only, so each pattern works as a `|>` filter on
//!   its lines (Loki's patterns don't always);
//! - clusters per level over all selected streams, not per stream;
//! - doesn't throttle training after evictions, nor hide patterns of fewer than 30 lines.

use std::{
    collections::{BTreeMap, HashMap},
    iter,
    sync::LazyLock,
    time::Duration,
};

use super::{
    Engine, Pattern, QueryError, eval, level,
    line::LogLine,
    logs::{self, Prepared},
    sql::{Direction, TimeRange},
};
use crate::{greptime::Schema, units::NANOS_PER_SEC};

/// Newest lines clustered per request.
const SAMPLE: usize = 10_000;
/// Most patterns returned, Loki's `maxPatterns`.
const MAX_PATTERNS: usize = 300;
/// Smallest bucket, Loki's `TimeResolution`.
const MIN_STEP: Duration = Duration::from_secs(10);

// Drain settings, from Loki's `DefaultConfig` and the limits in `train`.
const WILDCARD: &str = "<_>";
/// `similar tokens / tokens` a line needs to join a cluster
const SIM_THRESHOLD: (usize, usize) = (3, 10);
/// Tree levels below the token count level: `LogClusterDepth - 2`
const MAX_NODE_DEPTH: usize = 28;
const MAX_CHILDREN: usize = 15;
const MAX_CLUSTERS: usize = 300;
const MAX_LINE_LEN: usize = 3000;
const MIN_TOKENS: usize = 4;
const MAX_TOKENS: usize = 80;
const ROOT: usize = 0;

pub(super) async fn query(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared,
    range: TimeRange,
    step: Duration,
) -> Result<Vec<Pattern>, QueryError> {
    eval::points(range, step_ns(step), engine.limits.max_points)?;
    let lines = logs::select(
        engine,
        schema,
        query,
        range,
        Direction::Backward,
        SAMPLE,
        |_| true,
    )
    .await?;
    let lines = lines.into_iter().map(Sampled::from).collect();
    // Clustering is CPU-bound, so it stays off the async workers.
    match tokio::task::spawn_blocking(move || patterns(lines, step)).await {
        Ok(patterns) => Ok(patterns),
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

/// What clustering needs of a line.
#[derive(Debug)]
struct Sampled {
    ts_ns: i64,
    level: &'static str,
    line: String,
}

impl From<LogLine> for Sampled {
    fn from(line: LogLine) -> Self {
        Self {
            ts_ns: line.ts_ns,
            level: level_of(&line),
            line: line.line,
        }
    }
}

/// Clusters `lines` (newest first) per level and counts each pattern's lines per `step` (at
/// least 10s), most frequent pattern first.
fn patterns(mut lines: Vec<Sampled>, step: Duration) -> Vec<Pattern> {
    // Drain learns in arrival order.
    lines.reverse();
    let mut drains: BTreeMap<&str, Drain> = BTreeMap::new();
    let mut members: BTreeMap<(&str, usize), Vec<usize>> = BTreeMap::new();
    for (i, line) in lines.iter().enumerate() {
        let level = line.level;
        if let Some(id) = drains.entry(level).or_default().train(&line.line) {
            members.entry((level, id)).or_default().push(i);
        }
    }

    let step_ns = step_ns(step);
    let mut out = Vec::new();
    for ((level, id), indices) in members {
        // Lines of clusters evicted later are lost, as in Loki.
        let Some(pattern) = drains.get(level).and_then(|d| d.pattern(id)) else {
            continue;
        };
        let mut counts: BTreeMap<i64, u64> = BTreeMap::new();
        for line in indices.into_iter().filter_map(|i| lines.get(i)) {
            *counts
                .entry(line.ts_ns - line.ts_ns.rem_euclid(step_ns))
                .or_default() += 1;
        }
        out.push(Pattern {
            pattern,
            level: level.to_owned(),
            samples: samples(&counts, step_ns),
        });
    }
    let total = |p: &Pattern| p.samples.iter().map(|s| s.1).sum::<u64>();
    out.sort_by(|a, b| {
        total(b)
            .cmp(&total(a))
            .then_with(|| (&a.pattern, &a.level).cmp(&(&b.pattern, &b.level)))
    });
    out.truncate(MAX_PATTERNS);
    out
}

/// Bucket width, which is `step` but at least [`MIN_STEP`].
fn step_ns(step: Duration) -> i64 {
    i64::try_from(step.max(MIN_STEP).as_nanos()).unwrap_or(i64::MAX)
}

/// Loki's pattern level, which is the lowercased `detected_level` if it's a known level, else
/// `unknown`.
fn level_of(line: &LogLine) -> &'static str {
    let detected = line.metadata.get(level::LABEL).map_or("", String::as_str);
    level::LEVELS
        .iter()
        .map(|(_, level)| *level)
        .find(|l| l.eq_ignore_ascii_case(detected))
        .unwrap_or(level::UNKNOWN)
}

/// `(unix seconds, count)` per bucket from the first to the last bucket counted.
fn samples(counts: &BTreeMap<i64, u64>, step_ns: i64) -> Vec<(i64, u64)> {
    let (Some((&first, _)), Some((&last, _))) = (counts.first_key_value(), counts.last_key_value())
    else {
        return Vec::new();
    };
    iter::successors(Some(first), |t| t.checked_add(step_ns))
        .take_while(|t| *t <= last)
        .map(|t| (t / NANOS_PER_SEC, counts.get(&t).copied().unwrap_or(0)))
        .collect()
}

/// Splits a line at spaces and around `=` and punctuation, which become tokens of their own.
/// Also returns the number of spaces before each token and, last, after the final one.
fn tokenize(line: &str) -> (Vec<&str>, Vec<usize>) {
    let mut tokens = Vec::new();
    let mut spaces = vec![0];
    for (n, word) in line.split(' ').enumerate() {
        if n > 0
            && let Some(last) = spaces.last_mut()
        {
            *last += 1;
        }
        for piece in pieces(word) {
            tokens.push(piece);
            spaces.push(0);
        }
    }
    (tokens, spaces)
}

/// The non-empty parts of `word` between delimiters, and each delimiter on its own.
fn pieces(word: &str) -> impl Iterator<Item = &str> {
    let mut rest = word;
    iter::from_fn(move || {
        let len = match rest.find(is_delimiter) {
            Some(0) | None if rest.is_empty() => return None,
            Some(0) => rest.chars().next().map_or(1, char::len_utf8),
            Some(at) => at,
            None => rest.len(),
        };
        let (piece, tail) = rest.split_at(len);
        rest = tail;
        Some(piece)
    })
}

/// Whether `c` splits tokens. That is `=` and other ASCII punctuation except `_-.:/`. Symbols
/// such as `<+|$` stay in tokens, like in Loki. Unlike in Loki, non-ASCII punctuation stays too.
fn is_delimiter(c: char) -> bool {
    c.is_ascii_punctuation() && !"_-.:/$+<>^`|~".contains(c)
}

fn is_delimiter_token(token: &str) -> bool {
    let mut chars = token.chars();
    chars.next().is_some_and(is_delimiter) && chars.next().is_none()
}

/// The root's key for lines of `n` tokens, which is `n` as text.
fn count_key(n: usize) -> &'static str {
    static KEYS: LazyLock<Vec<String>> =
        LazyLock::new(|| (0..=MAX_TOKENS).map(|n| n.to_string()).collect());
    KEYS.get(n).map_or("", String::as_str)
}

/// Tree levels a line walks down: one per leading token, up to [`MAX_NODE_DEPTH`], but never
/// the last token.
fn depth(tokens: usize) -> usize {
    MAX_NODE_DEPTH.min(tokens).saturating_sub(1)
}

/// One Drain parser. A prefix tree, keyed by token count and then by the leading tokens (or
/// `<_>`), leads to the clusters a line may join.
#[derive(Debug)]
struct Drain {
    nodes: Vec<Node>,
    clusters: HashMap<usize, Cluster>,
    next_id: usize,
    /// Counts lines, to evict the least recently used cluster
    clock: u64,
}

#[derive(Debug, Default)]
struct Node {
    children: Vec<(String, usize)>,
    /// Clusters at a leaf, possibly including evicted ones
    clusters: Vec<usize>,
}

#[derive(Debug)]
struct Cluster {
    /// The tokens all its lines share, `<_>` where they differ
    tokens: Vec<String>,
    /// As returned by [`tokenize`], the same for all its lines
    spaces: Vec<usize>,
    used: u64,
}

impl Default for Drain {
    fn default() -> Self {
        Self {
            nodes: vec![Node::default()],
            clusters: HashMap::new(),
            next_id: 0,
            clock: 0,
        }
    }
}

impl Drain {
    /// Adds a line to the most similar cluster, or to a new one. `None` for lines Loki skips:
    /// too long, or too few or too many tokens.
    fn train(&mut self, line: &str) -> Option<usize> {
        if line.len() > MAX_LINE_LEN {
            return None;
        }
        let (tokens, spaces) = tokenize(line);
        if !(MIN_TOKENS..=MAX_TOKENS).contains(&tokens.len()) {
            return None;
        }
        self.clock += 1;
        if let Some(id) = self.search(&tokens, &spaces)
            && let Some(cluster) = self.clusters.get_mut(&id)
        {
            for (t, new) in cluster.tokens.iter_mut().zip(&tokens) {
                if t != new {
                    WILDCARD.clone_into(t);
                }
            }
            cluster.used = self.clock;
            return Some(id);
        }
        if self.clusters.len() >= MAX_CLUSTERS
            && let Some(lru) = self
                .clusters
                .iter()
                .min_by_key(|(_, c)| c.used)
                .map(|(&id, _)| id)
        {
            self.clusters.remove(&lru);
        }
        let id = self.next_id;
        self.next_id += 1;
        let tokens: Vec<String> = tokens.into_iter().map(str::to_owned).collect();
        self.add(id, &tokens);
        self.clusters.insert(
            id,
            Cluster {
                tokens,
                spaces,
                used: self.clock,
            },
        );
        Some(id)
    }

    fn child(&self, node: usize, key: &str) -> Option<usize> {
        self.nodes
            .get(node)?
            .children
            .iter()
            .find(|(k, _)| k == key)
            .map(|&(_, child)| child)
    }

    fn insert_child(&mut self, node: usize, key: &str) -> usize {
        let child = self.nodes.len();
        self.nodes.push(Node::default());
        if let Some(n) = self.nodes.get_mut(node) {
            n.children.push((key.to_owned(), child));
        }
        child
    }

    fn child_or_insert(&mut self, node: usize, key: &str) -> usize {
        self.child(node, key)
            .unwrap_or_else(|| self.insert_child(node, key))
    }

    /// The cluster most similar to the tokens among those at their leaf with the same spacing
    /// and punctuation, if similar enough. Ties go to the cluster with more wildcards.
    fn search(&self, tokens: &[&str], spaces: &[usize]) -> Option<usize> {
        let mut node = self.child(ROOT, count_key(tokens.len()))?;
        for token in tokens.iter().take(depth(tokens.len())) {
            node = self
                .child(node, token)
                .or_else(|| self.child(node, WILDCARD))?;
        }
        let mut best: Option<(usize, usize, usize)> = None;
        for &id in &self.nodes.get(node)?.clusters {
            let Some(c) = self.clusters.get(&id) else {
                continue;
            };
            let same_punctuation = c
                .tokens
                .iter()
                .zip(tokens)
                .all(|(c, t)| c == t || !(is_delimiter_token(c) || is_delimiter_token(t)));
            if c.spaces != spaces || !same_punctuation {
                continue;
            }
            let params = c.tokens.iter().filter(|t| *t == WILDCARD).count();
            let similar = c
                .tokens
                .iter()
                .zip(tokens)
                .filter(|(c, t)| *c != WILDCARD && c == *t)
                .count();
            if best.is_none_or(|(s, p, _)| (similar, params) > (s, p)) {
                best = Some((similar, params, id));
            }
        }
        let (similar, _, id) = best?;
        (similar * SIM_THRESHOLD.1 >= tokens.len() * SIM_THRESHOLD.0).then_some(id)
    }

    /// Adds a new cluster to the tree. Tokens with digits, and tokens arriving at a node that
    /// is full, take the wildcard branch.
    fn add(&mut self, id: usize, tokens: &[String]) {
        let mut node = self.child_or_insert(ROOT, count_key(tokens.len()));
        for token in tokens.iter().take(depth(tokens.len())) {
            if let Some(child) = self.child(node, token) {
                node = child;
                continue;
            }
            let wildcard = self.child(node, WILDCARD);
            let children = self.nodes.get(node).map_or(0, |n| n.children.len());
            // A full node keeps one slot for the wildcard branch.
            let full = children + usize::from(wildcard.is_none()) >= MAX_CHILDREN;
            node = if token.chars().any(char::is_numeric) || full {
                wildcard.unwrap_or_else(|| self.insert_child(node, WILDCARD))
            } else {
                self.insert_child(node, token)
            };
        }
        if let Some(leaf) = self.nodes.get_mut(node) {
            leaf.clusters.retain(|c| self.clusters.contains_key(c));
            leaf.clusters.push(id);
        }
    }

    /// The cluster's tokens with their spaces, `<_>` for those that vary. Any token containing
    /// `<`, like `<_>` itself, renders as `<_>`, since it could read as a capture.
    ///
    /// Only words vary, so a wildcard's text never holds a space or punctuation, and the text
    /// after it starts with one. `|>` takes the first match of each literal, so it matches the
    /// cluster's lines.
    fn pattern(&self, id: usize) -> Option<String> {
        let cluster = self.clusters.get(&id)?;
        let mut out = String::new();
        for (token, &spaces) in cluster.tokens.iter().zip(&cluster.spaces) {
            out.extend(iter::repeat_n(' ', spaces));
            out.push_str(if token.contains('<') { WILDCARD } else { token });
        }
        let trailing = cluster.spaces.last().copied().unwrap_or(0);
        out.extend(iter::repeat_n(' ', trailing));
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{engine::pipeline::Pipeline, logql};

    fn train(lines: &[String]) -> (Drain, Vec<Option<usize>>) {
        let mut drain = Drain::default();
        let ids = lines.iter().map(|l| drain.train(l)).collect();
        (drain, ids)
    }

    /// The distinct patterns of `lines`, in order of first appearance.
    fn patterns_of(lines: &[String]) -> Vec<String> {
        let (drain, ids) = train(lines);
        let mut out: Vec<String> = Vec::new();
        for id in ids.into_iter().flatten() {
            let p = drain.pattern(id).unwrap();
            if !out.contains(&p) {
                out.push(p);
            }
        }
        out
    }

    fn nginx() -> Vec<String> {
        let paths = ["/", "/api/users/42", "/static/app.js", "/login?next=%2F"];
        (0..40)
            .map(|i| {
                format!(
                    r#"10.0.{}.{} - - [07/Dec/2026:10:{:02}:{:02} +0000] "GET {} HTTP/1.1" {} {} "-" "Mozilla/5.0 (X11; Linux x86_64)""#,
                    i % 3,
                    i * 7 % 255,
                    i % 60,
                    i * 13 % 60,
                    paths[i % paths.len()],
                    [200, 304, 404][i % 3],
                    i * 97,
                )
            })
            .collect()
    }

    fn logfmt() -> Vec<String> {
        (0..30)
            .map(|i| {
                format!(
                    r#"ts=2026-12-07T10:00:{:02}.{:03}Z level=info caller=server.go:{} msg="request done" status={} duration={}ms"#,
                    i,
                    i * 37,
                    100 + i % 2,
                    [200, 201, 500][i % 3],
                    i * 3,
                )
            })
            .collect()
    }

    fn symfony() -> Vec<String> {
        let routes = ["app_home", "app_login", "blog_index"];
        (0..30)
            .map(|i| {
                let r = routes[i % routes.len()];
                format!(
                    r#"[2026-12-07T10:00:{:02}.{:06}+00:00] request.INFO: Matched route "{r}". {{"route":"{r}","route_parameters":{{"_route":"{r}"}},"request_uri":"https://example.com/{i}","method":"GET"}} []"#,
                    i % 60,
                    i * 4021,
                )
            })
            .collect()
    }

    /// Lines that stress the tokenizer and the pattern syntax.
    fn odd() -> Vec<String> {
        let mut lines = Vec::new();
        for i in 0..6 {
            lines.extend([
                format!("  indented line number {i} here"),
                format!("double  spaced  line {i}  end "),
                format!("html <b>bold {i}</b> and <_> literal <x{i}>"),
                format!(r#"quote "a\"b" and back\slash {i}\n tab	{i}"#),
                format!("multi\nline {i} stack trace at foo.bar({i})"),
                format!("unicode ünïcödé — {i} … done ok"),
                format!("a < b > c {i} <<{i}>> d"),
                format!("f(a{i}) g[b{i}) h{{c{i}}} end"),
                format!("x=1 y={i} z=\"{i} {i}\" w={i}"),
            ]);
        }
        // Differing punctuation past the tree's depth, which Loki merges into `<_>)`. That
        // wouldn't match `)b)`, as `|>` finds the first `)`.
        let prefix = "k ".repeat(MAX_NODE_DEPTH);
        lines.extend(["(a)", "[b)", ")b)"].map(|end| format!("{prefix}{end}")));
        lines
    }

    #[test]
    fn tokenizes_punctuation() {
        assert_eq!(
            tokenize(r#"ts=1 msg="hi there" path=/a/b-c_d.e:1"#),
            (
                vec![
                    "ts",
                    "=",
                    "1",
                    "msg",
                    "=",
                    "\"",
                    "hi",
                    "there",
                    "\"",
                    "path",
                    "=",
                    "/a/b-c_d.e:1"
                ],
                vec![0, 0, 0, 1, 0, 0, 0, 1, 0, 1, 0, 0, 0]
            )
        );
        // Symbols and non-ASCII stay in tokens; spaces are counted, also leading ones.
        assert_eq!(
            tokenize("  a<b>+$c  ü—x [1] "),
            (
                vec!["a<b>+$c", "ü—x", "[", "1", "]"],
                vec![2, 2, 1, 0, 0, 1]
            )
        );
        assert_eq!(tokenize(""), (vec![], vec![0]));
    }

    #[test]
    fn clusters_nginx() {
        // Like in Loki, a new word early in the line opens a new branch of the tree (and so a
        // new cluster) unless a wildcard branch exists, which tokens with digits create. A
        // query string adds tokens.
        assert_eq!(
            patterns_of(&nginx()),
            [
                r#"<_> - - [<_> +0000] "GET / HTTP/1.1" <_> <_> "-" "Mozilla/5.0 (X11; Linux x86_64)""#,
                r#"<_> - - [<_> +0000] "GET <_> HTTP/1.1" <_> <_> "-" "Mozilla/5.0 (X11; Linux x86_64)""#,
                r#"<_> - - [<_> +0000] "GET /login?next=%2F HTTP/1.1" <_> <_> "-" "Mozilla/5.0 (X11; Linux x86_64)""#,
            ]
        );
    }

    #[test]
    fn clusters_logfmt() {
        assert_eq!(
            patterns_of(&logfmt()),
            [r#"ts=<_> level=info caller=<_> msg="request done" status=<_> duration=<_>"#]
        );
    }

    #[test]
    fn clusters_symfony() {
        // One pattern per route.
        let pattern = |r: &str| {
            format!(
                r#"[<_>] request.INFO: Matched route "{r}". {{"route":"{r}","route_parameters":{{"_route":"{r}"}},"request_uri":"<_>","method":"GET"}} []"#
            )
        };
        assert_eq!(
            patterns_of(&symfony()),
            ["app_home", "app_login", "blog_index"].map(pattern)
        );
    }

    #[test]
    fn separates_different_messages() {
        let lines: Vec<String> = (0..10)
            .flat_map(|i| {
                [
                    format!("user {i} logged in from web"),
                    format!("disk /dev/sd{i} is {i}0% full"),
                    format!("connection to db-{i} lost, retrying in {i}s"),
                ]
            })
            .collect();
        assert_eq!(
            patterns_of(&lines),
            [
                "user <_> logged in from web",
                "disk <_> is <_>% full",
                "connection to <_> lost, retrying in <_>",
            ]
        );
    }

    #[test]
    fn skips_short_and_long_lines() {
        let mut drain = Drain::default();
        assert_eq!(drain.train("only three tokens"), None);
        assert_eq!(drain.train(&"x ".repeat(81)), None);
        assert_eq!(drain.train(&format!("a b c {}", "d".repeat(3000))), None);
        assert!(drain.train("now four tokens here").is_some());
    }

    #[test]
    fn evicts_least_recently_used() {
        let mut drain = Drain::default();
        let kept = drain.train("alpha beta gamma delta").unwrap();
        let ids: Vec<usize> = (0..MAX_CLUSTERS)
            .map(|i| {
                drain.train("alpha beta gamma delta");
                drain.train(&format!("t{i} u{i} v{i} w{i}")).unwrap()
            })
            .collect();
        assert_eq!(drain.clusters.len(), MAX_CLUSTERS);
        assert!(drain.pattern(kept).is_some());
        assert!(drain.pattern(ids[0]).is_none());
        assert!(drain.pattern(ids[1]).is_some());
    }

    #[test]
    fn keeps_punctuation_and_spacing() {
        let lines = [
            "get item (1) now",
            "get item [2] now",
            "get  item (3) now",
            "get item (4) now",
        ];
        assert_eq!(
            patterns_of(&lines.map(String::from)),
            [
                "get item (<_>) now",
                "get item [2] now",
                "get  item (3) now"
            ]
        );
    }

    /// Escapes like Drilldown's `escapeLabelValueInExactSelector`.
    fn quote(pattern: &str) -> String {
        let escaped = pattern
            .replace('\\', r"\\")
            .replace('"', r#"\""#)
            .replace('\n', r"\n");
        format!(r#"{{a="b"}} |> "{escaped}""#)
    }

    #[test]
    fn patterns_match_their_lines() {
        let lines: Vec<String> = [nginx(), logfmt(), symfony(), odd()].concat();
        let (drain, ids) = train(&lines);
        for (line, id) in lines.iter().zip(ids) {
            let Some(id) = id else { continue };
            let query = quote(&drain.pattern(id).unwrap());
            let log = logql::parse_log_expr(&query).unwrap();
            let mut entry = LogLine {
                line: line.clone(),
                ..LogLine::default()
            };
            assert!(
                Pipeline::new(&log.pipeline).unwrap().process(&mut entry),
                "{query} should match {line:?}"
            );
        }
    }

    fn line(ts_s: i64, level: &str, text: &str) -> LogLine {
        LogLine {
            ts_ns: ts_s * NANOS_PER_SEC,
            line: text.to_owned(),
            metadata: [(level::LABEL.to_owned(), level.to_owned())].into(),
            ..LogLine::default()
        }
    }

    #[test]
    fn counts_per_step_and_level() {
        let mut lines = vec![
            line(1000, "info", "user 1 logged in"),
            line(1001, "info", "user 2 logged in"),
            line(1035, "INFO", "user 3 logged in"),
            line(1005, "error", "user 4 logged in"),
            line(1010, "Custom", "user 5 logged in"),
            line(1010, "info", "too short"),
        ];
        // Newest first, as sampled.
        lines.sort_by_key(|l| -l.ts_ns);
        let sampled = |lines: Vec<LogLine>| lines.into_iter().map(Sampled::from).collect();
        let got = patterns(sampled(lines), Duration::from_secs(15));
        let summary: Vec<_> = got
            .iter()
            .map(|p| (p.pattern.as_str(), p.level.as_str(), p.samples.clone()))
            .collect();
        assert_eq!(
            summary,
            [
                (
                    "user <_> logged in",
                    "info",
                    vec![(990, 2), (1005, 0), (1020, 0), (1035, 1)]
                ),
                ("user 4 logged in", "error", vec![(1005, 1)]),
                ("user 5 logged in", "unknown", vec![(1005, 1)]),
            ]
        );
        // Steps under 10s count as 10s.
        let got = patterns(
            sampled(vec![line(1009, "info", "a b c d")]),
            Duration::from_secs(1),
        );
        assert_eq!(got[0].samples, [(1000, 1)]);
    }
}
