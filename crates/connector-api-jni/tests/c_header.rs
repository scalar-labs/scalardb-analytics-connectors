//! The C declarations this library mirrors (`src/ffi.rs`) are those of the
//! connector API's committed header.

use std::{collections::BTreeMap, fs, path::Path};

const HEADER: &str = "../connector-api/include/scalardb_analytics_connector.h";

#[test]
fn mirrored_declarations_match_the_header() {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    // The connector API's own configuration, so that both are written alike.
    let mut config =
        cbindgen::Config::from_file(crate_dir.join("../connector-api/cbindgen.toml")).unwrap();
    config.export.rename.clear();
    // The function table and every type it reaches.
    config.export.include = vec!["ScalardbAnalyticsConnectorApi".into()];
    let mut generated = Vec::new();
    cbindgen::Builder::new()
        .with_src(crate_dir.join("src/ffi.rs"))
        .with_config(config)
        .generate()
        .unwrap()
        .write(&mut generated);
    let mirrored = definitions(&String::from_utf8(generated).unwrap());
    let header = definitions(&fs::read_to_string(crate_dir.join(HEADER)).unwrap());

    assert!(mirrored.contains_key("ScalardbAnalyticsConnectorApi"));
    assert!(mirrored.contains_key("ScalardbAnalyticsConnectorError"));
    assert!(mirrored.contains_key("ScalardbAnalyticsConnectorTableMetadataResult"));
    assert!(mirrored.contains_key("ScalardbAnalyticsConnectorAnalyticsType"));
    for (name, definition) in &mirrored {
        assert_eq!(
            Some(definition),
            header.get(name),
            "{name} in src/ffi.rs differs from {HEADER}"
        );
    }
}

/// Returns the definitions of the structures and enumerations in C source,
/// by name, without comments; opaque declarations are not definitions.
fn definitions(source: &str) -> BTreeMap<String, String> {
    let lines: Vec<&str> = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect();
    let mut definitions = BTreeMap::new();
    let mut current: Option<Vec<&str>> = None;
    for line in lines {
        if line.starts_with("typedef struct ") || line.starts_with("typedef enum ") {
            if line.ends_with('{') {
                current = Some(vec![line]);
            }
        } else if let Some(definition) = current.as_mut() {
            definition.push(line);
            if let Some(name) = line.strip_prefix("} ") {
                let name = name.trim_end_matches(';').to_owned();
                definitions.insert(name, current.take().unwrap().join("\n"));
            }
        }
    }
    definitions
}
