//! An upload in parts: the plan the engine checks before it opens a multipart upload, the
//! presigned part a client sends, and the completion document the engine posts itself.

use crate::blobs::expect::{Sha256Digest, UploadExpectation};
use crate::blobs::{BlobPolicy, BlobRef};
use crate::error::EngineError;

/// The smallest part S3 accepts for every part but the last.
pub const MIN_PART_BYTES: u64 = 5 * 1024 * 1024;
/// The largest part S3 accepts.
pub const MAX_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// The most parts one multipart upload holds.
pub const MAX_PARTS: u64 = 10_000;
/// The part size of a kind that does not choose one: 16 MiB, well under the request caps of
/// common proxies and short enough to send within a one-minute read timeout on a slow link.
pub const DEFAULT_PART_BYTES: u64 = 16 * 1024 * 1024;

/// The header a client sends with each part, with the value of [`PartUpload::sha256_base64`].
/// It is signed into the URL, so the store refuses a part sent without it or with other bytes.
pub const PART_CHECKSUM_HEADER: &str = "x-amz-checksum-sha256";

/// One part of an upload in parts: send exactly `size` bytes with `PUT` to `url`, with the
/// header [`PART_CHECKSUM_HEADER`] set to `sha256_base64`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartUpload {
    number: u16,
    size: u64,
    url: String,
    sha256: Sha256Digest,
}

impl PartUpload {
    pub(crate) fn new(number: u16, size: u64, url: String, sha256: Sha256Digest) -> Self {
        Self {
            number,
            size,
            url,
            sha256,
        }
    }

    /// The 1-based part number.
    pub fn number(&self) -> u16 {
        self.number
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn sha256(&self) -> Sha256Digest {
        self.sha256
    }

    /// The value of the signed [`PART_CHECKSUM_HEADER`].
    pub fn sha256_base64(&self) -> String {
        self.sha256.to_base64()
    }

    /// The headers the client sets on the `PUT`. The URL also signs `content-length` at
    /// [`Self::size`]; every HTTP client sends it from the body, so a body of another size is
    /// refused like a body of other bytes.
    pub fn headers(&self) -> Vec<(&'static str, String)> {
        vec![(PART_CHECKSUM_HEADER, self.sha256_base64())]
    }
}

/// What `Mutation::blob_parts` returns: the reference and one presigned part per declared digest.
/// It cannot be serialized, like `UploadUrl`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobParts {
    reference: BlobRef,
    part_bytes: u64,
    parts: Vec<PartUpload>,
}

impl BlobParts {
    pub(crate) fn new(reference: BlobRef, part_bytes: u64, parts: Vec<PartUpload>) -> Self {
        Self {
            reference,
            part_bytes,
            parts,
        }
    }

    pub fn reference(&self) -> BlobRef {
        self.reference
    }

    /// The size of every part but the last.
    pub fn part_bytes(&self) -> u64 {
        self.part_bytes
    }

    pub fn parts(&self) -> &[PartUpload] {
        &self.parts
    }

    pub fn into_parts(self) -> Vec<PartUpload> {
        self.parts
    }
}

/// The number of parts of `size` bytes cut in `part_bytes` parts. An empty object has one part.
pub(crate) fn part_count(size: u64, part_bytes: u64) -> u64 {
    if size == 0 {
        return 1;
    }
    size.div_ceil(part_bytes)
}

/// The size of the 1-based part `number` of `size` bytes cut in `part_bytes` parts.
pub(crate) fn part_size(size: u64, part_bytes: u64, number: u64) -> u64 {
    let start = (number - 1) * part_bytes;
    part_bytes.min(size.saturating_sub(start))
}

/// Refuses a part size S3 would not accept for this kind, at registration.
pub(crate) fn validate_policy(kind: &str, policy: &BlobPolicy) -> Result<(), EngineError> {
    if !(MIN_PART_BYTES..=MAX_PART_BYTES).contains(&policy.part_bytes) {
        return Err(EngineError::Blob(format!(
            "blob kind {kind} sets part_bytes {}, outside the {MIN_PART_BYTES}..={MAX_PART_BYTES} \
             bytes S3 accepts for a part",
            policy.part_bytes
        )));
    }
    if part_count(policy.max_bytes, policy.part_bytes) > MAX_PARTS {
        return Err(EngineError::Blob(format!(
            "blob kind {kind} sets max_bytes {} in parts of {} bytes, more than the {MAX_PARTS} \
             parts of one multipart upload",
            policy.max_bytes, policy.part_bytes
        )));
    }
    Ok(())
}

/// Checks an upload in parts against the kind before anything is opened in the store.
pub(crate) fn plan(
    kind: &'static str,
    policy: &BlobPolicy,
    expect: &UploadExpectation,
    parts: &[Sha256Digest],
) -> Result<(), EngineError> {
    if expect.size > policy.max_bytes {
        return Err(EngineError::BlobOverPolicy {
            kind,
            size: expect.size,
            max_bytes: policy.max_bytes,
        });
    }
    let expected_parts = part_count(expect.size, policy.part_bytes) as usize;
    if parts.len() != expected_parts {
        return Err(EngineError::BlobPartsMismatch {
            kind,
            size: expect.size,
            part_bytes: policy.part_bytes,
            parts: parts.len(),
            expected_parts,
        });
    }
    Ok(())
}

/// The digests recorded on the row, concatenated in part order.
pub(crate) fn pack(parts: &[Sha256Digest]) -> Vec<u8> {
    parts.iter().flat_map(|digest| *digest.as_bytes()).collect()
}

pub(crate) fn unpack(bytes: &[u8]) -> Result<Vec<Sha256Digest>, EngineError> {
    if !bytes.len().is_multiple_of(32) {
        return Err(EngineError::Blob(
            "a recorded part_sha256 is not a whole number of 32-byte digests".into(),
        ));
    }
    Ok(bytes
        .chunks_exact(32)
        .map(|chunk| {
            let mut digest = [0u8; 32];
            digest.copy_from_slice(chunk);
            Sha256Digest::from_bytes(digest)
        })
        .collect())
}

/// A part the store holds, as `ListParts` names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredPart {
    pub number: u16,
    pub etag: String,
    pub size: u64,
}

/// The parts to complete with, in order, when the store holds every planned part at its
/// planned size; `None` while one is missing. A part of another size cannot complete.
pub(crate) fn ready_to_complete(
    size: u64,
    part_bytes: u64,
    digests: &[Sha256Digest],
    stored: &[StoredPart],
) -> Result<Option<Vec<(StoredPart, Sha256Digest)>>, String> {
    let by_number: std::collections::HashMap<u64, &StoredPart> = stored
        .iter()
        .map(|part| (u64::from(part.number), part))
        .collect();
    let mut ready = Vec::with_capacity(digests.len());
    for (index, digest) in digests.iter().enumerate() {
        let number = index as u64 + 1;
        let Some(part) = by_number.get(&number).copied() else {
            return Ok(None);
        };
        if part.size != part_size(size, part_bytes, number) {
            return Err("part_size_mismatch".to_string());
        }
        ready.push((part.clone(), *digest));
    }
    Ok(Some(ready))
}

/// The `CompleteMultipartUpload` body, with the SHA-256 of each part: the upload is opened
/// with the SHA-256 checksum algorithm, so the store checks each part against it.
pub(crate) fn completion_body(parts: &[(StoredPart, Sha256Digest)]) -> String {
    let mut body = String::from("<CompleteMultipartUpload>");
    for (part, digest) in parts {
        body.push_str("<Part><PartNumber>");
        body.push_str(&part.number.to_string());
        body.push_str("</PartNumber><ETag>");
        body.push_str(&escape(&part.etag));
        body.push_str("</ETag><ChecksumSHA256>");
        body.push_str(&digest.to_base64());
        body.push_str("</ChecksumSHA256></Part>");
    }
    body.push_str("</CompleteMultipartUpload>");
    body
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[cfg(test)]
#[path = "parts_tests.rs"]
mod tests;
