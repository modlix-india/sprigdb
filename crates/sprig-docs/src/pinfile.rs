//! `docs/pack.sha256`: the docs pack this source tree builds, checked in
//! beside the pages.
//!
//! ```text
//! # comments
//! version = "0.0.1"
//! pack = "<64 hex: the trailing SHA-256 of a pack built from these docs, or empty>"
//! content = "<64 hex: Pack::content_sha256, the pack without its embeddings>"
//! model = "<the embedding model's id>"
//! model_sha256 = "<64 hex: the model files' digest>"
//! ```
//!
//! `build.rs` reads the file with this same module (it uses only `std`) and
//! compiles the values into the binary ([`crate::pack::pinned`]); a node
//! then refuses or flags a pack that has other contents or another model
//! (`pack`, when known, is a shortcut: those exact bytes). `docs-pack hash`
//! writes the file from the pages without the model (and empties `pack`
//! when the contents changed); `docs-pack --write-hash` also records the
//! pack it built; `docs-pack verify` checks the file.

/// The file's values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinFile {
    /// The release the pack describes.
    pub version: String,
    /// The trailing SHA-256 of a pack built from these docs, lower-case
    /// hexadecimal; empty when none was built since they changed.
    pub pack: String,
    /// The SHA-256 of the pack's contents without the embeddings,
    /// lower-case hexadecimal: what the pages give without the model.
    pub content: String,
    /// The embedding model's id.
    pub model: String,
    /// The model files' digest, lower-case hexadecimal.
    pub model_sha256: String,
}

/// The file's name under `docs/`.
pub const FILE_NAME: &str = "pack.sha256";

/// The file's keys, in the order written.
const KEYS: [&str; 5] = ["version", "pack", "content", "model", "model_sha256"];

/// The comment the file starts with.
const HEADER: &str = "\
# The docs pack this source tree builds. sprig-docs compiles these values into
# the binary, and a node refuses or flags a pack with other contents or another
# model. After a change under docs/, run (no model needed, a few seconds):
#   cargo run -p sprig-docs-gen --no-default-features --bin docs-pack -- hash
# `docs-pack --model <dir> --write-hash` also records the pack it built (`pack`).
# Checked by sprig-docs-gen's tests and `docs-pack verify`.
";

fn is_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl PinFile {
    /// Parses the file's text.
    ///
    /// # Errors
    /// A line that isn't a comment or `key = "value"`, an unknown or
    /// repeated key, a missing key, or a digest that isn't 64 lower-case
    /// hexadecimal digits.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut values: [Option<String>; 5] = Default::default();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (k, v) = line
                .split_once('=')
                .ok_or_else(|| format!("line {}: expected key = \"value\"", n + 1))?;
            let (k, v) = (k.trim(), v.trim());
            let v = v
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .filter(|v| !v.contains('"') && !v.contains('\\'))
                .ok_or_else(|| format!("line {}: the value must be in double quotes", n + 1))?;
            let i = KEYS
                .iter()
                .position(|x| *x == k)
                .ok_or_else(|| format!("line {}: unknown key {k}", n + 1))?;
            if values[i].replace(v.to_owned()).is_some() {
                return Err(format!("line {}: {k} given twice", n + 1));
            }
        }
        let [version, pack, content, model, model_sha256] = values;
        let need = |v: Option<String>, k: &str| v.ok_or_else(|| format!("{k} is missing"));
        let f = Self {
            version: need(version, "version")?,
            pack: need(pack, "pack")?,
            content: need(content, "content")?,
            model: need(model, "model")?,
            model_sha256: need(model_sha256, "model_sha256")?,
        };
        if !f.pack.is_empty() && !is_hex64(&f.pack) {
            return Err("pack must be empty or 64 lower-case hexadecimal digits".into());
        }
        for (k, v) in [("content", &f.content), ("model_sha256", &f.model_sha256)] {
            if !is_hex64(v) {
                return Err(format!("{k} must be 64 lower-case hexadecimal digits"));
            }
        }
        if f.version.is_empty() {
            return Err("version is empty".into());
        }
        Ok(f)
    }

    /// The file's text.
    #[must_use]
    pub fn render(&self) -> String {
        format!(
            "{HEADER}version = \"{}\"\npack = \"{}\"\ncontent = \"{}\"\nmodel = \"{}\"\nmodel_sha256 = \"{}\"\n",
            self.version, self.pack, self.content, self.model, self.model_sha256
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> PinFile {
        PinFile {
            version: "0.0.1".into(),
            pack: "a".repeat(64),
            content: "b".repeat(64),
            model: "BAAI/bge-small-en-v1.5".into(),
            model_sha256: "c".repeat(64),
        }
    }

    #[test]
    fn round_trips_and_refuses_bad_files() {
        let f = sample();
        let text = f.render();
        assert!(text.starts_with('#'));
        assert_eq!(PinFile::parse(&text), Ok(f.clone()));
        // Keys in any order, blank lines and comments.
        let shuffled = format!(
            "\n# x\nmodel_sha256 = \"{}\"\nmodel = \"{}\"\ncontent = \"{}\"\n  pack = \"{}\"\nversion = \"0.0.1\"\n",
            f.model_sha256, f.model, f.content, f.pack
        );
        assert_eq!(PinFile::parse(&shuffled), Ok(f.clone()));
        let without = |k: &str| {
            text.lines()
                .filter(|l| !l.starts_with(&format!("{k} ")))
                .collect::<Vec<_>>()
                .join("\n")
        };
        assert!(
            PinFile::parse(&without("pack"))
                .unwrap_err()
                .contains("pack is missing")
        );
        assert!(PinFile::parse(&format!("{text}pack = \"{}\"\n", f.pack)).is_err());
        assert!(PinFile::parse(&text.replace(&f.pack, &"A".repeat(64))).is_err());
        assert!(PinFile::parse(&text.replace(&f.pack, "abc")).is_err());
        // An empty pack: none built since the docs changed.
        let empty = PinFile {
            pack: String::new(),
            ..f.clone()
        };
        assert_eq!(PinFile::parse(&empty.render()), Ok(empty));
        assert!(PinFile::parse(&text.replace(&f.content, "")).is_err());
        assert!(PinFile::parse(&format!("{text}colour = \"red\"\n")).is_err());
        assert!(PinFile::parse(&format!("{text}just words\n")).is_err());
        assert!(PinFile::parse(&text.replace("\"0.0.1\"", "0.0.1")).is_err());
    }
}
