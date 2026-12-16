use std::time::Duration;

use super::*;

const MIB: u64 = 1024 * 1024;

fn digest(byte: u8) -> Sha256Digest {
    Sha256Digest::from_bytes([byte; 32])
}

fn policy(max_bytes: u64, part_bytes: u64) -> BlobPolicy {
    BlobPolicy::new(max_bytes, Duration::from_secs(60)).with_part_bytes(part_bytes)
}

#[test]
fn the_parts_cover_the_size_and_only_the_last_is_shorter() {
    assert_eq!(part_count(0, 16 * MIB), 1);
    assert_eq!(part_count(16 * MIB, 16 * MIB), 1);
    assert_eq!(part_count(16 * MIB + 1, 16 * MIB), 2);
    assert_eq!(part_count(500_000_000, 16 * MIB), 30);
    assert_eq!(part_size(40 * MIB, 16 * MIB, 1), 16 * MIB);
    assert_eq!(part_size(40 * MIB, 16 * MIB, 3), 8 * MIB);
}

#[test]
fn a_digest_count_that_does_not_cut_the_size_is_refused_before_any_store_call() {
    let refusal = plan(
        "dossier",
        &policy(100 * MIB, 16 * MIB),
        &UploadExpectation::new(40 * MIB, digest(0)),
        &[digest(1), digest(2)],
    )
    .expect_err("40 MiB in 16 MiB parts is three parts, not two");
    assert!(matches!(
        refusal,
        EngineError::BlobPartsMismatch {
            parts: 2,
            expected_parts: 3,
            ..
        }
    ));
}

#[test]
fn a_size_over_the_kind_maximum_is_refused_with_blob_over_policy() {
    let refusal = plan(
        "dossier",
        &policy(32 * MIB, 16 * MIB),
        &UploadExpectation::new(40 * MIB, digest(0)),
        &[digest(1), digest(2), digest(3)],
    )
    .expect_err("over the maximum");
    assert!(matches!(refusal, EngineError::BlobOverPolicy { .. }));
}

#[test]
fn a_part_size_s3_would_refuse_is_refused_at_registration() {
    assert!(validate_policy("k", &policy(MIB, MIN_PART_BYTES - 1)).is_err());
    assert!(validate_policy("k", &policy(MIB, MAX_PART_BYTES + 1)).is_err());
    assert!(validate_policy("k", &policy(MAX_PARTS * MIN_PART_BYTES + 1, MIN_PART_BYTES)).is_err());
    assert!(validate_policy("k", &policy(500_000_000, DEFAULT_PART_BYTES)).is_ok());
}

#[test]
fn the_recorded_digests_round_trip_in_part_order() {
    let digests = vec![digest(1), digest(2), digest(3)];
    assert_eq!(unpack(&pack(&digests)).unwrap(), digests);
    assert!(unpack(&[0u8; 33]).is_err());
}

fn stored(number: u16, size: u64) -> StoredPart {
    StoredPart {
        number,
        etag: format!("\"etag-{number}\""),
        size,
    }
}

#[test]
fn the_upload_completes_only_when_every_planned_part_is_stored_at_its_size() {
    let digests = [digest(1), digest(2)];
    let size = 6 * MIB;
    let part = 5 * MIB;
    assert_eq!(
        ready_to_complete(size, part, &digests, &[stored(1, part)]).unwrap(),
        None
    );
    let ready = ready_to_complete(size, part, &digests, &[stored(2, MIB), stored(1, part)])
        .unwrap()
        .expect("both parts are stored");
    assert_eq!(ready[0].0.number, 1);
    assert_eq!(ready[1].1, digest(2));
    assert_eq!(
        ready_to_complete(size, part, &digests, &[stored(1, part), stored(2, 2 * MIB)]),
        Err("part_size_mismatch".to_string())
    );
}

#[test]
fn the_completion_names_each_part_with_its_etag_and_checksum() {
    let body = completion_body(&[(stored(1, 5), digest(0))]);
    assert_eq!(
        body,
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>\
         <ETag>&quot;etag-1&quot;</ETag>\
         <ChecksumSHA256>AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=</ChecksumSHA256>\
         </Part></CompleteMultipartUpload>"
    );
}
