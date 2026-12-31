use std::fs;
use std::path::{Path, PathBuf};

const BEGINS_ON_A_CONNECTION_THE_CALLER_HOLDS: [&str; 3] = [
    "pipeline/ops_promote.rs",
    "relays/outbox/adopt.rs",
    "schema/released.rs",
];

fn sources_that_begin(folder: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(folder).expect("read a source folder") {
        let path = entry.expect("a source entry").path();
        if path.is_dir() {
            sources_that_begin(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let text = fs::read_to_string(&path).expect("read a source file");
            if [
                ".begin()",
                ".begin_with(",
                ".try_begin",
                ".try_acquire(",
                "\"BEGIN",
            ]
            .iter()
            .any(|begins| text.contains(begins))
            {
                found.push(path);
            }
        }
    }
}

#[test]
fn every_transaction_on_the_pool_begins_through_this_module() {
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();

    sources_that_begin(&sources, &mut found);

    let this_test = sources.join("transaction/tests.rs");
    found.retain(|path| path != &this_test);
    found.sort();
    assert_eq!(
        found,
        BEGINS_ON_A_CONNECTION_THE_CALLER_HOLDS.map(|file| sources.join(file))
    );
}
