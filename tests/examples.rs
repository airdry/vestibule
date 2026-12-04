//! Documentation examples must stay runnable: every YAML file under
//! `docs/examples/` is loaded through `Config::from_str`, so a doc example
//! that fails validation is a test failure and documentation cannot drift
//! from the parser.

use std::fs;
use std::path::Path;

use vestibule::config::Config;

/// Collects `*.yaml` files under `docs/examples/`, relative to the crate
/// root (integration tests run with the crate root as the working
/// directory).
fn example_files() -> Vec<std::path::PathBuf> {
    let dir = Path::new("docs/examples");
    let mut entries: Vec<std::path::PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("read {dir:?}: {error}"))
        .filter_map(|entry| {
            let path = entry.expect("dir entry").path();
            path.extension()
                .is_some_and(|ext| ext == "yaml")
                .then_some(path)
        })
        .collect();
    entries.sort();
    assert!(
        !entries.is_empty(),
        "docs/examples/ must ship at least one example configuration"
    );
    entries
}

#[test]
fn every_documentation_example_parses_and_validates() {
    for path in example_files() {
        let yaml =
            fs::read_to_string(&path).unwrap_or_else(|error| panic!("read {path:?}: {error}"));
        let result = Config::from_str(&yaml, &path.display().to_string());
        assert!(
            result.is_ok(),
            "example {} failed validation: {:?}",
            path.display(),
            result.err()
        );
    }
}

#[test]
fn the_sample_stack_reference_config_still_parses() {
    let yaml =
        fs::read_to_string("sample-apps/vestibule.yaml").expect("read sample-apps/vestibule.yaml");
    Config::from_str(&yaml, "sample-apps/vestibule.yaml")
        .expect("the sample stack reference config must stay valid");
}
