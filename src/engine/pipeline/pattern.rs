//! Loki's pattern syntax: literal text with `<name>` captures and `<_>` wildcards, for the
//! `pattern` parser and the `|>` line filter.

#[derive(Debug, Clone, PartialEq, Eq)]
enum Node {
    Literal(String),
    /// `_` is the unnamed wildcard.
    Capture(String),
}

#[derive(Debug)]
pub(super) struct Pattern {
    nodes: Vec<Node>,
    names: Vec<String>,
}

/// `<name>` at the start of `s`, with `name` like `[A-Za-z_][A-Za-z0-9_]*`.
fn capture_at(s: &str) -> Option<&str> {
    let inner = s.strip_prefix('<')?;
    let name = inner.get(..inner.find('>')?)?;
    let mut chars = name.chars();
    let first = chars.next()?;
    ((first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_'))
    .then_some(name)
}

fn lex(s: &str) -> Vec<Node> {
    let mut nodes = Vec::new();
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if let Some(name) = capture_at(rest) {
            nodes.push(Node::Capture(name.to_owned()));
            rest = rest.get(name.len() + 2..).unwrap_or_default();
            continue;
        }
        match nodes.last_mut() {
            Some(Node::Literal(lit)) => lit.push(c),
            _ => nodes.push(Node::Literal(c.to_string())),
        }
        rest = rest.get(c.len_utf8()..).unwrap_or_default();
    }
    nodes
}

fn is_named(name: &str) -> bool {
    name != "_"
}

impl Pattern {
    fn lex_checked(s: &str) -> Result<Vec<Node>, String> {
        let nodes = lex(s);
        if nodes
            .windows(2)
            .any(|w| matches!(w, [Node::Capture(_), Node::Capture(_)]))
        {
            return Err(format!(
                "invalid pattern {s:?}: consecutive captures are not allowed"
            ));
        }
        Ok(nodes)
    }

    /// For the `pattern` parser, which needs a named capture and unique names.
    pub(super) fn parser(s: &str) -> Result<Self, String> {
        let nodes = Self::lex_checked(s)?;
        let mut names: Vec<String> = Vec::new();
        for node in &nodes {
            if let Node::Capture(name) = node
                && is_named(name)
            {
                if names.contains(name) {
                    return Err(format!(
                        "invalid pattern {s:?}: duplicate capture name ({name})"
                    ));
                }
                names.push(name.clone());
            }
        }
        if names.is_empty() {
            return Err(format!(
                "invalid pattern {s:?}: at least one capture is required"
            ));
        }
        Ok(Self { nodes, names })
    }

    /// For the `|>` line filter, which allows only `<_>` wildcards.
    pub(super) fn line_filter(s: &str) -> Result<Self, String> {
        let nodes = Self::lex_checked(s)?;
        if let Some(Node::Capture(name)) = nodes
            .iter()
            .find(|n| matches!(n, Node::Capture(c) if is_named(c)))
        {
            return Err(format!(
                "invalid pattern {s:?}: named captures are not allowed: found '<{name}>'"
            ));
        }
        Ok(Self {
            nodes,
            names: Vec::new(),
        })
    }

    pub(super) fn names(&self) -> &[String] {
        &self.names
    }

    /// The named captures, in order. A leading literal must start the line. Every capture runs
    /// up to the first occurrence of the literal after it; when that literal is missing, the
    /// capture takes the rest of the line and matching stops.
    pub(super) fn captures<'l>(&self, line: &'l str) -> Vec<&'l str> {
        let mut caps = Vec::new();
        if line.is_empty() {
            return caps;
        }
        let mut rest = line;
        // The capture waiting for the end of its text
        let mut open: Option<&str> = None;
        for node in &self.nodes {
            let lit = match node {
                Node::Capture(name) => {
                    open = Some(name);
                    continue;
                }
                Node::Literal(lit) => lit.as_str(),
            };
            let at = match open {
                Some(_) => rest.find(lit),
                None => rest.starts_with(lit).then_some(0),
            };
            let Some(at) = at else { break };
            if let Some(name) = open.take()
                && is_named(name)
            {
                caps.push(rest.get(..at).unwrap_or_default());
            }
            rest = rest.get(at + lit.len()..).unwrap_or_default();
        }
        if let Some(name) = open
            && is_named(name)
        {
            caps.push(rest);
        }
        caps
    }

    /// Whether the line matches, for the `|>` filter. Literals must appear in order, captures
    /// must not be empty, and the line must end where the pattern does. Like in Loki, a leading
    /// literal may appear anywhere in the line.
    pub(super) fn matches(&self, line: &str) -> bool {
        let mut rest = line;
        let mut after_capture = false;
        for node in &self.nodes {
            match node {
                Node::Capture(_) => after_capture = true,
                Node::Literal(lit) => {
                    let Some(at) = rest.find(lit.as_str()) else {
                        return false;
                    };
                    if after_capture && at == 0 {
                        return false;
                    }
                    rest = rest.get(at + lit.len()..).unwrap_or_default();
                    after_capture = false;
                }
            }
        }
        // A trailing capture needs text left; a trailing literal must end the line.
        after_capture != rest.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixtures() {
        // Pattern, line, captures, whether `|>` matches.
        let cases: &[(&str, &str, &[&str], bool)] = &[
            (
                "user <name> logged in",
                "user alice logged in",
                &["alice"],
                true,
            ),
            (
                "user <name> logged<rest>",
                "user bob logged",
                &["bob", ""],
                false,
            ),
            ("<a>user <b> in", "user carol in", &["", "carol"], false),
            ("<a> x<b>", " x", &["", ""], false),
            ("<a>-<b>", "1-2", &["1", "2"], true),
            ("<all>", " x y ", &[" x y "], true),
            ("<host>:<_>", "db.local:5432", &["db.local"], true),
            ("<host>:<_>", "db.local", &["db.local"], false),
            (
                r#"<ip> - - [<_>] "<method> <uri> <_>" <code> <bytes>"#,
                r#"10.1.2.3 - - [09/Dec/2026:10:00:00 +0000] "POST /api/v2/items HTTP/2.0" 201 512"#,
                &["10.1.2.3", "POST", "/api/v2/items", "201", "512"],
                true,
            ),
            (
                "<level> [<thread>]<_> took <ms>ms<_>",
                "WARN [pool-2 worker] Cache.java:88 - flush took 37ms total",
                &["WARN", "pool-2 worker", "37"],
                true,
            ),
        ];
        for (pattern, line, captures, matches) in cases {
            let p = Pattern::parser(pattern).unwrap();
            assert_eq!(p.captures(line), *captures, "{pattern} on {line}");
            assert_eq!(p.matches(line), *matches, "{pattern} on {line}");
        }
    }

    #[test]
    fn invalid() {
        for p in ["<_>", "foo", "<a><b>", "<a> <a>"] {
            assert!(Pattern::parser(p).is_err(), "{p}");
        }
        assert!(Pattern::line_filter("<a> foo").is_err());
        assert!(Pattern::line_filter("<_><_>").is_err());
        assert!(Pattern::line_filter("").unwrap().matches(""));
        assert!(
            Pattern::line_filter("<_> error <_>")
                .unwrap()
                .matches("level=x error y")
        );
    }
}
