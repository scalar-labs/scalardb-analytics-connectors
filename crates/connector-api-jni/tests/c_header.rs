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
    let mut mirrored = definitions(&String::from_utf8(generated).unwrap());
    let header_source = fs::read_to_string(crate_dir.join(HEADER)).unwrap();
    let header = definitions(&header_source);

    // The header copies the Arrow stream from the Arrow specification instead
    // of generating it, so it is written differently: its members are
    // compared by name and order.
    let stream = mirrored
        .remove("ArrowArrayStream")
        .expect("src/ffi.rs declares the Arrow stream's members");
    assert_eq!(
        member_names(&stream),
        member_names(arrow_stream(&header_source)),
        "ArrowArrayStream in src/ffi.rs differs from {HEADER}"
    );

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

/// Returns the header's copy of the Arrow stream, `struct ArrowArrayStream`.
fn arrow_stream(header: &str) -> &str {
    let start = header
        .find("struct ArrowArrayStream {")
        .expect("the header defines the Arrow stream");
    let end = start + header[start..].find("};").unwrap();
    &header[start..end]
}

/// Returns the member names of a C structure definition, in order: the name
/// of a function pointer `(*name)`, or the last word of another member.
fn member_names(definition: &str) -> Vec<String> {
    definition
        .lines()
        .skip(1)
        .map(str::trim)
        .filter(|line| line.ends_with(';') && !line.starts_with('}'))
        .map(|line| match line.find("(*") {
            Some(start) => line[start + 2..line[start..].find(')').unwrap() + start].to_owned(),
            None => line
                .trim_end_matches(';')
                .rsplit([' ', '*'])
                .next()
                .unwrap()
                .to_owned(),
        })
        .collect()
}
