//! What crosses to Hex, and the few helpers shared with `hex/sqlite`, from
//! which they are copied (`crates/hex-runtime/src/sqlite.rs`).

use hex_ffi::{record, variant, Bytes};

/// A value of a column or an argument. `Sql.Bool` is sent as `Int`, since
/// SQLite stores booleans as 0 and 1.
#[variant]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Text(String),
    Blob(Bytes),
}

/// What a statement gives: `changed` rows, and the rowid `inserted` by an
/// `INSERT` or `REPLACE` that changed a row.
#[record]
pub struct Answer {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub changed: i64,
    pub inserted: Option<i64>,
}

/// Why a call failed: SQLite's code, such as `SQLITE_CONSTRAINT_UNIQUE`,
/// or `""` when the database could not be reached at all.
#[record]
pub struct Failure {
    pub code: String,
    pub message: String,
}

/// The file of a URL: `file:app.db`, `sqlite:app.db`, `file:///tmp/a.db`,
/// or `:memory:` after either scheme, as Turso's client takes them.
pub(crate) fn path_of(url: &str) -> Result<String, Failure> {
    let rest = match url.find(':') {
        Some(at) => &url[at + 1..],
        None => url,
    };
    let rest = match rest.strip_prefix("//") {
        // `file:///tmp/a.db` and `file://localhost/tmp/a.db`.
        Some(after) if after.starts_with('/') => after,
        Some(after) => match after.strip_prefix("localhost/") {
            Some(path) => &after[after.len() - path.len() - 1..],
            None => after,
        },
        None => rest,
    };
    let rest = rest.split('#').next().unwrap_or("");
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    if path.is_empty() {
        return Err(Failure {
            code: String::new(),
            message: format!(
                "\"{url}\" names no database file; write sqlite:app.db, \
                 or sqlite::memory: for one in memory"
            ),
        });
    }
    if query.is_empty() {
        Ok(path.to_string())
    } else {
        // SQLite reads `?mode=ro` and the like from a `file:` URI.
        Ok(format!("file:{path}?{query}"))
    }
}

/// Whether `sql` starts with `INSERT` or `REPLACE`, after spaces and
/// comments.
pub(crate) fn inserts(sql: &str) -> bool {
    let mut rest = sql.trim_start();
    loop {
        if let Some(after) = rest.strip_prefix("--") {
            rest = after.split_once('\n').map(|(_, r)| r).unwrap_or("");
        } else if let Some(after) = rest.strip_prefix("/*") {
            rest = after.split_once("*/").map(|(_, r)| r).unwrap_or("");
        } else {
            break;
        }
        rest = rest.trim_start();
    }
    let word: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();
    word.eq_ignore_ascii_case("insert") || word.eq_ignore_ascii_case("replace")
}

/// `1 argument`, `2 arguments`; `1 was`, `2 were`.
pub(crate) fn counted(n: usize, word: &str) -> String {
    match (n, word) {
        (1, _) => format!("1 {word}"),
        (_, "was") => format!("{n} were"),
        _ => format!("{n} {word}s"),
    }
}
