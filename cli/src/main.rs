use serde::Deserialize;
use std::{collections::HashMap, env, error::Error, fs, io, process};

#[derive(Deserialize)]
struct Snapshot {
    format: u32,
    tenant: String,
    items: Vec<Item>,
}

#[derive(Deserialize)]
struct Item {
    id: String,
    kind: String,
    parent: Option<String>,
    content: String,
    version: i64,
}

fn validate(raw: &str, tenant: &str) -> Result<usize, Box<dyn Error>> {
    let snap: Snapshot = serde_json::from_str(raw)?;
    if snap.format != 1 || snap.tenant != tenant || snap.items.len() > 10_000 {
        return Err(
            "format, tenant or item count differs from the expected snapshot contract".into(),
        );
    }
    let mut records = HashMap::new();
    for item in &snap.items {
        let valid_id = !item.id.is_empty()
            && item.id.len() <= 100
            && item
                .id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-');
        if !valid_id
            || item.content.trim().is_empty()
            || item.content.encode_utf16().count() > 10_000
            || item.version <= 0
            || records.insert(&item.id, &item.kind).is_some()
        {
            return Err(format!("invalid or duplicate record {}", item.id).into());
        }
    }
    for item in &snap.items {
        let expected = match item.kind.as_str() {
            "project" if item.parent.is_none() => continue,
            "task" => "project",
            "comment" => "task",
            _ => return Err(format!("invalid kind or parent for {}", item.id).into()),
        };
        let actual = item
            .parent
            .as_ref()
            .and_then(|p| records.get(p))
            .map(|v| v.as_str());
        if actual != Some(expected) {
            return Err(format!("{} needs a {} parent", item.id, expected).into());
        }
    }
    Ok(snap.items.len())
}

fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [action, tenant, path] if action == "validate" => {
            let count = validate(&fs::read_to_string(path)?, tenant)?;
            println!("Valid snapshot for tenant {tenant}, {count} records");
        }
        [action, tenant, base] if action == "export" => {
            let token =
                env::var("TENANT_TOKEN").map_err(|_| io::Error::other("set TENANT_TOKEN"))?;
            let url = format!("{}/snapshot", base.trim_end_matches('/'));
            let mut response = ureq::get(&url)
                .header("Authorization", &format!("Bearer {token}"))
                .call()?;
            let body = response
                .body_mut()
                .with_config()
                .limit(150 * 1024 * 1024)
                .read_to_string()?;
            validate(&body, tenant)?;
            println!("{body}");
        }
        _ => {
            return Err(
                "usage: tenant-snapshot export TENANT BASE_URL | validate TENANT FILE".into(),
            )
        }
    }
    Ok(())
}

fn main() {
    if let Err(err) = run() {
        eprintln!("{err}");
        process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_references_and_tenant() {
        let good = r#"{"format":1,"tenant":"A","items":[{"id":"p","kind":"project","content":"a","version":1},
            {"id":"t","kind":"task","parent":"p","content":"b","version":2}]}"#;
        assert_eq!(validate(good, "A").unwrap(), 2);
        assert!(validate(good, "B").is_err());
        assert!(validate(&good.replace("\"parent\":\"p\"", "\"parent\":\"x\""), "A").is_err());
    }
}
