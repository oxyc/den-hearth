//! Prometheus text exposition, written by hand: the format is a few dozen lines of printing, and a client library
//! would be a dependency for it. Every addon's `/metrics` is built from these.

use std::fmt::{Display, Write};

/// One HELP/TYPE block and its samples: `(labels, value)` pairs, where `labels` is the inside of the braces
/// (`kind="upstream"`) and an empty one is an unlabelled series. Labels may be borrowed or built per scrape.
pub fn family<L: AsRef<str>, V: Display>(
    out: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    samples: &[(L, V)],
) {
    // Writing to a String cannot fail.
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    for (labels, value) in samples {
        sample(out, name, labels.as_ref(), value);
    }
}

/// The `<addon>_build_info` gauge every addon publishes, so one query across the stack shows what each box runs:
/// always 1, its one label the running version.
pub fn build_info(out: &mut String, name: &str, help: &str, version: &str) {
    series(out, name, "gauge", help, &format!("version=\"{version}\""), 1);
}

/// One HELP/TYPE block and its single sample.
pub fn series(out: &mut String, name: &str, kind: &str, help: &str, labels: &str, value: impl Display) {
    family(out, name, kind, help, &[(labels, value)]);
}

/// One sample line, without a HELP/TYPE block, for a family that is written a row at a time.
pub fn sample(out: &mut String, name: &str, labels: &str, value: impl Display) {
    if labels.is_empty() {
        let _ = writeln!(out, "{name} {value}");
    } else {
        let _ = writeln!(out, "{name}{{{labels}}} {value}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_family_is_help_type_and_its_samples() {
        let mut out = String::new();
        series(&mut out, "x_build_info", "gauge", "The build.", "version=\"1\"", 1);
        series(&mut out, "x_up", "gauge", "Up.", "", 7u64);
        family(&mut out, "x_fails", "counter", "Fails.", &[("kind=\"a\"", 2u64), ("kind=\"b\"", 3)]);
        assert_eq!(
            out,
            "# HELP x_build_info The build.\n# TYPE x_build_info gauge\nx_build_info{version=\"1\"} 1\n\
             # HELP x_up Up.\n# TYPE x_up gauge\nx_up 7\n\
             # HELP x_fails Fails.\n# TYPE x_fails counter\nx_fails{kind=\"a\"} 2\nx_fails{kind=\"b\"} 3\n"
        );
    }

    #[test]
    fn build_info_and_owned_labels_write_what_series_and_family_do() {
        let mut by_hand = String::new();
        series(&mut by_hand, "x_build_info", "gauge", "The build.", "version=\"1.2.3\"", 1);
        family(&mut by_hand, "x_t", "counter", "T.", &[("tier=\"a\"", 1.5f64)]);
        family::<&str, i64>(&mut by_hand, "x_empty", "counter", "None yet.", &[]);

        let mut shared = String::new();
        build_info(&mut shared, "x_build_info", "The build.", "1.2.3");
        family(&mut shared, "x_t", "counter", "T.", &[(format!("tier=\"{}\"", "a"), 1.5f64)]);
        family::<String, i64>(&mut shared, "x_empty", "counter", "None yet.", &[]);
        assert_eq!(shared, by_hand);
    }
}
