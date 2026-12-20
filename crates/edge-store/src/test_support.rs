//! Test helpers shared by the edge-store test modules.

use std::path::PathBuf;

/// A unique temporary root for one test, under the target directory of
/// the current build.
pub fn temp_root(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "edge-store-test-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    root
}
