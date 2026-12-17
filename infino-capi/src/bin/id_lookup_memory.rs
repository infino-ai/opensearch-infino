//! Resident memory under writes with id lookups between them, through the
//! bridge's own entry points.
//!
//! Appends batches of documents under random uuid-style ids and, before
//! each batch, asks which of its ids the table holds, the way the plugin
//! does ahead of an append. Prints the process's resident memory and the
//! elapsed time as the table grows, so two builds of the bridge (an
//! allocator change, say) can be compared on the same load.
//!
//!   id_lookup_memory <catalog uri> [rows] [in | stored | none]
//!
//! `in` asks with one `osid IN (...)` statement per thousand ids, the read
//! the bridge falls back to; `stored` asks with one `infino_stored` call
//! for the batch; `none` asks nothing. Rows default to 1,000,000 in
//! batches of 5,000, asked with `stored`. Linux reads resident memory from
//! /proc; elsewhere it asks `ps`.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::process::ExitCode;
use std::time::Instant;

use infino_capi::{
    infino_close, infino_ensure_table, infino_free_string, infino_index_batch, infino_open,
    infino_sql, infino_stored,
};

/// Documents per append.
const BATCH_ROWS: usize = 5_000;
/// Ids per `IN` statement, as the bridge's fallback asks them.
const IDS_PER_LOOKUP: usize = 1_000;
/// Rows between printed measurements.
const REPORT_EVERY_ROWS: usize = 100_000;
const TABLE: &str = "lookups";

/// Resident memory of this process, in MiB.
fn resident_mib() -> u64 {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let kib = status
            .lines()
            .find_map(|l| l.strip_prefix("VmRSS:"))
            .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok());
        if let Some(kib) = kib {
            return kib / 1024;
        }
    }
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps runs");
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        / 1024
}

/// A uuid-style id from a 64-bit state, so ids share no prefix a term
/// index could exploit.
fn next_id(state: &mut u64) -> String {
    let mut word = || {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    };
    let (a, b) = (word(), word());
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        a >> 32,
        (a >> 16) & 0xffff,
        a & 0xffff,
        b >> 48,
        b & 0xffff_ffff_ffff
    )
}

/// Takes a bridge string, returning it as Rust and freeing it.
fn take(s: *mut c_char) -> String {
    if s.is_null() {
        return String::new();
    }
    let out = unsafe { CStr::from_ptr(s) }.to_string_lossy().into_owned();
    unsafe { infino_free_string(s) };
    out
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let Some(uri) = args.get(1) else {
        eprintln!("usage: id_lookup_memory <catalog uri> [rows] [in | stored | none]");
        return ExitCode::FAILURE;
    };
    let rows: usize = args
        .get(2)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let mode = args.get(3).map_or("stored", String::as_str);
    if !matches!(mode, "in" | "stored" | "none") {
        eprintln!("lookup mode is in, stored or none, not {mode}");
        return ExitCode::FAILURE;
    }

    let uri = CString::new(uri.as_str()).expect("uri");
    let h = unsafe { infino_open(uri.as_ptr()) };
    if h.is_null() {
        eprintln!("open failed");
        return ExitCode::FAILURE;
    }
    let name = CString::new(TABLE).expect("name");
    let mapping = CString::new(r#"{"properties":{"title":{"type":"text"},"n":{"type":"long"}}}"#)
        .expect("mapping");
    let made = take(unsafe { infino_ensure_table(h, name.as_ptr(), mapping.as_ptr()) });
    if made.contains("\"error\"") {
        eprintln!("ensure_table: {made}");
        return ExitCode::FAILURE;
    }

    let start = Instant::now();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut written = 0;
    println!("rows,resident_mib,secs");
    while written < rows {
        let ids: Vec<String> = (0..BATCH_ROWS).map(|_| next_id(&mut state)).collect();
        let osids: Vec<CString> = ids
            .iter()
            .map(|id| CString::new(id.as_str()).expect("id"))
            .collect();
        let osid_ptrs: Vec<*const c_char> = osids.iter().map(|s| s.as_ptr()).collect();
        // Which of the batch's ids the table holds: none, since they are new.
        if mode == "stored" {
            let found = take(unsafe {
                infino_stored(h, name.as_ptr(), osid_ptrs.as_ptr(), BATCH_ROWS as c_int, 0)
            });
            if found.contains("\"error\"") || found.is_empty() {
                eprintln!("stored: {found}");
                return ExitCode::FAILURE;
            }
        }
        for chunk in ids.chunks(IDS_PER_LOOKUP).filter(|_| mode == "in") {
            let list = chunk
                .iter()
                .map(|id| format!("'{id}'"))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = CString::new(format!(
                "SELECT osid FROM \"{TABLE}\" WHERE osid IN ({list})"
            ))
            .expect("sql");
            let found = take(unsafe { infino_sql(h, sql.as_ptr()) });
            if found.contains("\"error\"") {
                eprintln!("lookup: {found}");
                return ExitCode::FAILURE;
            }
        }
        let sources: Vec<CString> = (0..BATCH_ROWS)
            .map(|i| {
                CString::new(format!(
                    r#"{{"title":"document {} of the lookup load","n":{}}}"#,
                    written + i,
                    written + i
                ))
                .expect("source")
            })
            .collect();
        let source_ptrs: Vec<*const c_char> = sources.iter().map(|s| s.as_ptr()).collect();
        let indexed = take(unsafe {
            infino_index_batch(
                h,
                name.as_ptr(),
                osid_ptrs.as_ptr(),
                source_ptrs.as_ptr(),
                BATCH_ROWS as c_int,
            )
        });
        if !indexed.contains(&format!("\"ok\":{BATCH_ROWS}")) {
            eprintln!("index_batch: {indexed}");
            return ExitCode::FAILURE;
        }
        written += BATCH_ROWS;
        if written % REPORT_EVERY_ROWS == 0 {
            println!("{written},{},{}", resident_mib(), start.elapsed().as_secs());
        }
    }
    unsafe { infino_close(h) };
    ExitCode::SUCCESS
}
