use std::collections::BTreeMap;

pub type Labels = BTreeMap<String, String>;

/// One log entry while it moves through a pipeline.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct LogLine {
    /// Unix nanoseconds
    pub ts_ns: i64,
    pub line: String,
    /// Stream labels, from the table's label columns that are set
    pub stream: Labels,
    /// Loki structured metadata, including the derived `detected_level`
    pub metadata: Labels,
    /// Labels extracted by parser stages and `label_format`
    pub parsed: Labels,
}

impl LogLine {
    /// Looks a label up like Loki does: parsed labels, then structured metadata, then stream.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.parsed
            .get(name)
            .or_else(|| self.metadata.get(name))
            .or_else(|| self.stream.get(name))
            .map(String::as_str)
    }

    /// All labels merged, in the same precedence as `get`.
    #[must_use]
    pub fn all_labels(&self) -> Labels {
        let mut all = self.stream.clone();
        all.extend(self.metadata.iter().map(|(k, v)| (k.clone(), v.clone())));
        all.extend(self.parsed.iter().map(|(k, v)| (k.clone(), v.clone())));
        all
    }
}

/// Owned label pairs.
#[cfg(test)]
pub(crate) fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}
