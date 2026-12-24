//! Fuzzes replayable stateful action traces.

#![no_main]

use helix_db_testkit::trace::ReplayTrace;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(trace) = ReplayTrace::from_json(data) else {
        return;
    };
    let encoded = trace
        .to_json()
        .expect("validated replay trace must serialize");
    let decoded =
        ReplayTrace::from_json(&encoded).expect("serialized replay trace must deserialize");
    assert_eq!(decoded, trace);
});
