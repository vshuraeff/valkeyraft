//! the files of deploy/monitoring use what a node exports: names, labels and the words that a label can have.
//! promtool knows none of that, it runs the rules on the series that alerts.test.yaml gives them.
//! docs/operations names the same metrics, words and alerts, and is compared here too

use serde_json::Value;

use super::*;
use crate::config::Rule;

/// what the scrape adds to each sample
const SCRAPE: [&str; 3] = ["job", "instance", "cluster"];
/// labels whose value is not a word of this program
const OPEN: [&str; 4] = ["peer", "version", "commit", "max_level"];

type Labels = BTreeMap<String, String>;
/// by its full name, the labels of each sample
type Exported = BTreeMap<String, Vec<Labels>>;

/// at run time: the path at compile time is that of the first worktree that shared the build cache
fn read(path: &str) -> String {
    let path = std::env::var("CARGO_MANIFEST_DIR").expect("run by cargo") + path;
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"))
}

fn rules() -> String {
    read("/../../deploy/monitoring/alerts.yaml")
}

fn word(text: &str) -> &str {
    let end = text.find(|c: char| !c.is_ascii_alphanumeric() && c != '_');
    &text[..end.unwrap_or(text.len())]
}

/// the inside of `{}` in a sample or in a selector
fn labels(text: &str) -> Labels {
    let pairs = text.split(',').map(str::trim).filter(|l| !l.is_empty());
    let pair = |label: &str| {
        let value = label.split('"').nth(1).expect("a quoted value");
        (word(label).to_owned(), value.to_owned())
    };
    pairs.map(pair).collect()
}

/// what a node exports. a metric without a sample has no labels
fn exported() -> Exported {
    let status = status();
    serves(&status);
    let mut out = BTreeMap::new();
    let mut metrics = parse(&text(&status));
    // it has names of its own, and another role in the others
    for (name, (kind, samples)) in parse(&text(&super::arbiter())) {
        let all = metrics.entry(name).or_insert((kind, BTreeMap::new()));
        all.1.extend(samples);
    }
    for (name, (kind, samples)) in metrics {
        if samples.is_empty() {
            assert_ne!(kind, "histogram", "{name}");
            out.insert(name.clone(), vec![Labels::new()]);
        }
        for sample in samples.keys() {
            let (suffix, inside) = sample.split_once('{').unwrap();
            let sample = labels(inside.strip_suffix('}').unwrap());
            let all: &mut Vec<_> = out.entry(name.clone() + suffix).or_default();
            all.push(sample);
        }
    }
    out
}

/// each name of a metric with the labels behind it
fn selectors(text: &str) -> Vec<(String, Labels)> {
    let found = text.match_indices("valkeyraft_").map(|(at, _)| {
        let name = word(&text[at..]);
        let inside = text[at + name.len()..].strip_prefix('{');
        let inside = inside.map(|rest| rest.split_once('}').expect("a closed selector").0);
        (name.to_owned(), labels(inside.unwrap_or_default()))
    });
    found.collect()
}

/// one query, or a text with queries. gives how many metrics it names, and a text without one is no query
fn check(query: &str, exported: &Exported) -> usize {
    let selectors = selectors(query);
    if selectors.is_empty() {
        return 0;
    }
    let mut known: BTreeSet<&str> = SCRAPE.into();
    for (name, matchers) in &selectors {
        let samples = exported.get(name);
        let samples = samples.unwrap_or_else(|| panic!("no node exports {name}: {query}"));
        known.extend(samples.iter().flatten().map(|(label, _)| label.as_str()));
        for (label, value) in matchers {
            if SCRAPE.contains(&label.as_str()) {
                continue;
            }
            let has: BTreeSet<_> = samples.iter().filter_map(|s| s.get(label)).collect();
            assert!(!has.is_empty(), "{name} has no label {label}: {query}");
            for word in value.split('|').filter(|_| !OPEN.contains(&label.as_str())) {
                let there = has.contains(&word.to_owned());
                assert!(there, "{name} never has {label}={word}: {query}");
            }
        }
    }
    let lists = [
        " by (",
        " on (",
        " ignoring (",
        " group_left (",
        " group_right (",
    ];
    let listed = lists.iter().flat_map(|list| query.split(list).skip(1));
    for label in listed.flat_map(list).filter(|label| !label.is_empty()) {
        assert!(known.contains(label), "no label {label}: {query}");
    }
    selectors.len()
}

/// the labels up to the end of a list
fn list(text: &str) -> impl Iterator<Item = &str> {
    text.split(')').next().unwrap().split(',').map(str::trim)
}

/// the labels that each series of the answer has. it knows the forms of queries that these files use
fn answer(query: &str, exported: &Exported) -> BTreeSet<String> {
    assert!(!query.contains(" without ("), "not known here: {query}");
    // what comes behind it takes series away and adds no label
    let query = query.split(" unless ").next().unwrap();
    let mut parts = query.split(" or ").map(|part| {
        let mut labels: BTreeSet<String> = match part.split_once(" by (") {
            Some((_, by)) => list(by).map(str::to_owned).collect(),
            None => {
                let first = selectors(part).into_iter().next();
                let samples = first.iter().flat_map(|(name, _)| &exported[name]);
                let own = samples.flat_map(|sample| sample.keys().cloned());
                own.chain(SCRAPE.map(str::to_owned)).collect()
            }
        };
        if let Some((_, replaced)) = part.split_once("label_replace(") {
            // the first text that is not the value of a matcher
            let (_, added) = replaced.split_once(", \"").unwrap();
            labels.insert(word(added).to_owned());
        }
        if part.contains("histogram_quantile(") {
            assert!(labels.remove("le"), "{query}");
        }
        labels
    });
    let first = parts.next().unwrap();
    for other in parts {
        assert_eq!(first, other, "the parts differ: {query}");
    }
    first
}

/// each alert by its name, with its lines
fn alerts(rules: &str) -> BTreeMap<&str, &str> {
    let alerts = rules.split("- alert: ").skip(1);
    alerts
        .map(|alert| alert.split_once('\n').unwrap())
        .collect()
}

fn line<'a>(alert: &'a str, key: &str) -> &'a str {
    let mut lines = alert.lines().map(str::trim_start);
    let value = lines.find_map(|l| l.strip_prefix(key)?.strip_prefix(": "));
    value.unwrap_or_else(|| panic!("no {key}: {alert}"))
}

#[test]
fn the_alerts_use_what_a_node_exports() {
    let (exported, rules) = (exported(), rules());
    for metric in [
        "peer_queue_bytes",
        "clients",
        "clients_max",
        "clients_refused_total",
        "subscribers",
        "subscriber_bytes",
        "acl_log_entries",
        "revocations_total",
        "auth_failures_total",
        "subscribers_closed_total",
        "peer_sent_bytes_total",
        "peer_received_bytes_total",
        "wal_written_bytes_total",
        "requests_total",
        "write_seconds_bucket",
        "write_seconds_sum",
        "write_seconds_count",
        "wal_free_bytes",
    ] {
        let name = format!("valkeyraft_{metric}");
        assert!(exported.contains_key(&name), "no node exports {name}");
    }
    let series = read("/../../deploy/monitoring/alerts.test.yaml");
    for (name, alert) in alerts(&rules) {
        let expr = line(alert, "expr");
        // an answer of prometheus itself
        let own = expr.contains("up{job=");
        assert_ne!(check(expr, &exported) > 0, own, "{name}");
        // nodes of two clusters can have the same job and instance, and not each scrape names the cluster
        let keeps = ![" by (", " on ("].iter().any(|list| expr.contains(list));
        let ignored = expr.split(" ignoring (").skip(1).flat_map(list);
        let keeps = keeps && !ignored.into_iter().any(|label| SCRAPE.contains(&label));
        assert!(keeps, "{name} loses labels of the scrape");
        let labels = answer(expr, &exported);
        for label in alert.split("$labels.").skip(1).map(word) {
            assert!(labels.contains(label), "{name} has no label {label}");
        }
        let runbook = line(alert, "runbook").trim_matches(['"', '\'']);
        let (page, entry) = runbook.split_once('#').unwrap_or((runbook, "whole"));
        assert!(page.ends_with(".md") && !entry.is_empty(), "{name}");
        let fires = series.contains(&format!("alertname=\"{name}\""));
        assert!(fires, "no series for {name}");
    }

    let mut seen = 0;
    for line in series.lines() {
        check(line, &exported);
        for (name, mut labels) in selectors(line) {
            for of_scrape in ["job", "instance"] {
                assert!(labels.remove(of_scrape).is_some(), "{line}");
            }
            labels.remove("cluster");
            let whole = |sample: &Labels| sample.keys().eq(labels.keys());
            assert!(exported[&name].iter().any(whole), "{line}");
            seen += 1;
        }
    }
    assert!(seen > 0);
}

/// no stop that the settings of a node allow is reported as one that does not end
#[test]
fn the_alert_of_a_stop_waits_longer_than_any_planned_one() {
    let most = |name| {
        let mut settings = crate::config::SETTINGS.iter();
        let found = settings.find_map(|(setting, _, rule)| match rule {
            Rule::Number(_, most) if *setting == name => Some(*most),
            _ => None,
        });
        found.unwrap()
    };
    let longest = most("drain_delay_ms") + most("drain_timeout_ms");
    let rules = rules();
    let minutes = line(alerts(&rules)["ValkeyRaftDrainStuck"], "for").strip_suffix('m');
    assert!(minutes.unwrap().parse::<u64>().unwrap() * 60_000 > longest);
}

fn dashboard() -> String {
    read("/../../deploy/monitoring/grafana-dashboard.json")
}

fn items(json: &Value) -> impl Iterator<Item = &Value> {
    json.as_array().into_iter().flatten()
}

fn texts<'a>(json: &'a Value, out: &mut Vec<&'a str>) {
    match json {
        Value::Object(fields) => fields.values().for_each(|value| texts(value, out)),
        Value::Array(items) => items.iter().for_each(|item| texts(item, out)),
        Value::String(text) => out.push(text),
        _ => {}
    }
}

/// grafana shows a panel without a column, a colour or a name when nothing has the field, and says nothing
#[test]
fn the_dashboard_names_only_what_its_queries_give() {
    let (exported, raw) = (exported(), dashboard());
    let json: Value = serde_json::from_str(&raw).unwrap();
    let variables = &json["templating"]["list"];
    let variables: Vec<_> = items(variables).map(|v| v["name"].as_str()).collect();
    for used in raw.split('$').skip(1) {
        let used = word(used.trim_start_matches('{'));
        let known = used == "__rate_interval" || variables.contains(&Some(used));
        assert!(known, "no variable {used}");
    }
    for values in raw.split("label_values(").skip(1) {
        let (metric, label) = values.split_once(", ").unwrap();
        assert!(answer(metric, &exported).contains(word(label)), "{values}");
    }
    // one that is added needs its fields and variables looked at here
    let links = raw.matches("\"links\":").count();
    assert_eq!(links, raw.matches("\"links\": []").count(), "a link");

    for panel in items(&json["panels"]).filter(|panel| panel["type"] != "row") {
        let title = &panel["title"];
        let mut fields = BTreeSet::new();
        for target in items(&panel["targets"]) {
            let expr = target["expr"].as_str().unwrap();
            let of_one = expr.matches("cluster=\"$cluster\"}").count();
            let names = selectors(expr).len() + expr.matches("(up{").count();
            assert_eq!(of_one, names, "of all clusters: {expr}");
            fields = answer(expr, &exported);
            let legend = target["legendFormat"].as_str().unwrap();
            for label in legend.split("{{").skip(1).map(word) {
                assert!(fields.contains(label), "{title}: no {label} for {legend}");
            }
        }
        if panel["type"] != "table" {
            // the labels of a series are no fields
            fields.clear();
        }
        let has = |fields: &BTreeSet<String>, name: &str, place: &str| {
            assert!(
                fields.contains(name),
                "{title}: no field {name} for {place}"
            );
        };
        for change in items(&panel["transformations"]) {
            let (id, options) = (change["id"].as_str().unwrap(), &change["options"]);
            match id {
                "filterFieldsByName" => {
                    let names = items(&options["include"]["names"]);
                    let names: Vec<_> = names.map(|name| name.as_str().unwrap()).collect();
                    names.iter().for_each(|name| has(&fields, name, id));
                    fields = names.into_iter().map(str::to_owned).collect();
                }
                "organize" => {
                    for (place, names) in options.as_object().unwrap() {
                        let names = names.as_object().unwrap().keys();
                        names.for_each(|name| has(&fields, name, place));
                    }
                    let new = |name: String| match options["renameByName"][&name].as_str() {
                        Some(new) => new.to_owned(),
                        None => name,
                    };
                    fields = fields.into_iter().map(new).collect();
                }
                _ => panic!("{title}: {id} is not known here"),
            }
        }
        for rule in items(&panel["fieldConfig"]["overrides"]) {
            assert_eq!(rule["matcher"]["id"], "byName", "{title}: not known here");
            has(
                &fields,
                rule["matcher"]["options"].as_str().unwrap(),
                "an override",
            );
        }
        for sort in items(&panel["options"]["sortBy"]) {
            has(&fields, sort["displayName"].as_str().unwrap(), "the order");
        }
    }
}

#[test]
fn the_dashboard_uses_what_a_node_exports_and_the_limits_of_the_alerts() {
    let (exported, rules) = (exported(), rules());
    let alerts = alerts(&rules);
    let json: Value = serde_json::from_str(&dashboard()).unwrap();
    let mut all = Vec::new();
    texts(&json, &mut all);
    let named: usize = all.iter().map(|query| check(query, &exported)).sum();
    assert!(named > 0);

    let mut limits = 0;
    for panel in items(&json["panels"]) {
        let text = panel["description"].as_str().unwrap_or_default();
        let mut numbers = Vec::new();
        for (at, _) in text.match_indices("ValkeyRaft") {
            let alert = word(&text[at..]);
            let alert = alerts.get(alert);
            let expr = line(
                alert.unwrap_or_else(|| panic!("no such alert: {text}")),
                "expr",
            );
            let parts = expr.split(|c: char| !c.is_ascii_digit() && c != '.');
            numbers.extend(parts.filter_map(|part| part.parse::<f64>().ok()));
        }
        let steps = &panel["fieldConfig"]["defaults"]["thresholds"]["steps"];
        for step in items(steps) {
            // 0 and 1 are the margin of the votes, which no rule has as a number
            let limit = step["value"].as_f64().unwrap_or_default().abs();
            if limit != 0.0 && limit != 1.0 {
                assert!(numbers.contains(&limit), "{limit} is in no rule: {text}");
                limits += 1;
            }
        }
    }
    assert!(limits > 0);
}

fn guide(page: &str) -> String {
    read(&format!("/../../docs/operations/{page}"))
}

/// the text under a heading, up to the next one of its level or above
fn entry<'a>(page: &'a str, heading: &str) -> &'a str {
    let (_, text) = page
        .split_once(&format!("\n{heading}\n"))
        .unwrap_or_else(|| panic!("no {heading}"));
    let level = heading.split(' ').next().unwrap().len();
    let mut code = false;
    let mut end = 0;
    for line in text.split_inclusive('\n') {
        // a comment in a block of commands begins like a heading
        code ^= line.trim_start().starts_with("```");
        let marks = line.bytes().take_while(|b| *b == b'#').count();
        if !code && (1..=level).contains(&marks) {
            break;
        }
        end += line.len();
    }
    &text[..end]
}

/// what stands in code in the first cell of each row
fn rows(text: &str) -> Vec<(&str, &str)> {
    let rows = text.lines().map(str::trim_start);
    rows.filter_map(|row| row.strip_prefix("| `")?.split_once('`'))
        .collect()
}

/// the name that github gives to a heading of plain words
fn anchor(heading: &str) -> String {
    let words = heading.trim_start_matches('#').trim().to_lowercase();
    let kept = words
        .chars()
        .filter(|c| c.is_alphanumeric() || " -_".contains(*c));
    kept.map(|c| if c == ' ' { '-' } else { c }).collect()
}

const PAGES: [&str; 6] = [
    "install.md",
    "configure.md",
    "security.md",
    "monitoring.md",
    "upgrade.md",
    "runbook.md",
];

#[test]
fn the_guide_names_each_metric_and_alert_and_no_other() {
    let (exported, rules) = (exported(), rules());
    let page = guide("monitoring.md");
    let told: BTreeMap<_, _> = rows(entry(&page, "## Metrics")).into_iter().collect();
    let names = METRICS
        .iter()
        .map(|metric| format!("valkeyraft_{}", metric.0));
    let names: BTreeSet<_> = names.collect();
    let rows_of: BTreeSet<_> = told.keys().map(|name| (*name).to_owned()).collect();
    assert_eq!(rows_of, names);
    for (name, kind, _, later, _) in METRICS {
        let full = format!("valkeyraft_{name}");
        let row = told[full.as_str()];
        assert_eq!(row.contains("| Later. "), *later, "{name}");
        assert_eq!(
            row.contains("Histogram: "),
            kind.word() == "histogram",
            "{name}"
        );
        let samples = exported
            .get(&full)
            .or_else(|| exported.get(&(full.clone() + "_sum")));
        for label in samples.unwrap().iter().flat_map(BTreeMap::keys) {
            assert!(
                row.contains(&format!("`{label}`")),
                "{name}: no label {label}"
            );
        }
    }
    let alerts = alerts(&rules);
    let told: BTreeSet<_> = rows(entry(&page, "## Alerts"))
        .into_iter()
        .map(|row| row.0)
        .collect();
    assert_eq!(told, alerts.keys().copied().collect());
    for page in PAGES {
        let text = guide(page);
        for (at, _) in text.match_indices("valkeyraft_") {
            let name = word(&text[at..]);
            let known = name == "valkeyraft_" || names.contains(name);
            assert!(known, "{page}: no metric {name}");
        }
        for (at, _) in text.match_indices("ValkeyRaft") {
            let name = word(&text[at..]);
            let known = name == "ValkeyRaft" || alerts.contains_key(name);
            assert!(known, "{page}: no alert {name}");
        }
    }
}

#[test]
fn the_runbook_has_an_entry_for_each_alert_and_reason() {
    let runbook = guide("runbook.md");
    let anchors: BTreeSet<_> = runbook
        .lines()
        .filter(|l| l.starts_with('#'))
        .map(anchor)
        .collect();
    let rules = rules();
    for (name, alert) in alerts(&rules) {
        let target = line(alert, "runbook").trim_matches(['"', '\'']);
        let Some((page, entry)) = target.split_once('#') else {
            assert!(PAGES.contains(&target), "{name}: no page {target}");
            continue;
        };
        assert_eq!(page, "runbook.md", "{name}");
        // the one alert whose entry is the reason word, with hyphens
        let wanted: Vec<_> = if entry.starts_with("{{") {
            assert_eq!(
                entry, r#"{{ $labels.reason | reReplaceAll "_" "-" }}"#,
                "{name}"
            );
            let words = line(alert, "expr").split('"').nth(1).unwrap();
            words
                .split('|')
                .map(|word| word.replace('_', "-"))
                .collect()
        } else {
            vec![entry.to_owned()]
        };
        for entry in wanted {
            assert!(anchors.contains(&entry), "{name}: no entry {entry}");
        }
    }

    let words = rows(entry(&runbook, "## Not ready"));
    let words = words
        .into_iter()
        .map(|row| row.0)
        .filter(|word| !word.contains(' '));
    assert!(
        words.eq(Reason::ALL.map(Reason::word)),
        "the reason words of not-ready"
    );
    let refused: BTreeSet<_> = rows(entry(&runbook, "## Peer refused"))
        .into_iter()
        .map(|row| row.0)
        .collect();
    assert_eq!(refused, crate::transport::REFUSED.into());
}

/// each command that empties a backend stands in one entry, in the order of the contract (decisions C9)
#[test]
fn one_entry_says_how_to_empty_a_backend() {
    let contract = read("/../../docs/decisions.md");
    let (_, list) = contract
        .split_once("\n  4. Flush: ")
        .expect("the list of C9");
    let list = list.split(". ").next().unwrap();
    let list: Vec<_> = list.split('`').skip(1).step_by(2).collect();
    assert_eq!(list.first(), Some(&"FLUSHALL SYNC"));

    let runbook = guide("runbook.md");
    let empty = entry(&runbook, "## Empty a backend");
    let sent = empty
        .lines()
        .filter_map(|line| line.trim().strip_prefix("backend "));
    let sent: Vec<_> = sent
        .filter(|sent| sent.contains("FLUSH") || sent.contains("RESET"))
        .collect();
    assert_eq!(sent, list);
    for page in PAGES {
        let text = guide(page).replace(empty, "");
        for command in ["FLUSH", "LOG RESET", "HOTKEYS RESET"] {
            assert!(
                !text.contains(command),
                "{page}: {command} outside of its entry"
            );
        }
    }
}

#[test]
fn the_installation_names_the_image_of_the_profile() {
    assert!(guide("install.md").contains(valkeyraft_backend::PROFILE_IMAGE));
}
