//! The multipart calls of the object store. The engine opens, lists, completes and aborts an
//! upload with its own credentials on the internal endpoint; the client only sends the parts,
//! each on a URL presigned for the public endpoint with its SHA-256 signed in.

use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::CONTENT_TYPE;
use rusty_s3::S3Action;
use rusty_s3::actions::{CreateMultipartUpload, ListParts};
use sha2::{Digest as _, Sha256};

use crate::blobs::expect::Sha256Digest;
use crate::blobs::object::ObjectStore;
use crate::blobs::parts::{PART_CHECKSUM_HEADER, StoredPart};
use crate::chain::describe;
use crate::error::EngineError;

const CHECKSUM_ALGORITHM_HEADER: &str = "x-amz-checksum-algorithm";
const SHA256: &str = "SHA256";
/// Signed into a part URL so the store refuses a body of another size.
const CONTENT_LENGTH: &str = "content-length";
const SIGNED_FOR: Duration = Duration::from_secs(60);

/// What a completion attempt found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Completion {
    Completed,
    /// The store no longer knows the upload: completed earlier, aborted, or expired.
    UnknownUpload,
    /// The store refused to complete the upload with these parts, with its error code.
    Refused(String),
}

fn fault(what: &str, error: impl std::error::Error) -> EngineError {
    EngineError::Blob(format!("{what}: {}", describe(&error)))
}

impl ObjectStore {
    /// Opens a multipart upload with the SHA-256 checksum algorithm, so the store checks every
    /// part against the digest signed into its URL.
    pub(crate) async fn create_multipart(
        &self,
        object_key: &str,
        content_type: &str,
    ) -> Result<String, EngineError> {
        let mut action = self
            .internal
            .create_multipart_upload(Some(&self.credentials), object_key);
        action
            .headers_mut()
            .insert(CHECKSUM_ALGORITHM_HEADER, SHA256);
        action.headers_mut().insert("content-type", content_type);
        let url = action.sign(SIGNED_FOR);
        let response = self
            .http
            .post(url)
            .header(CHECKSUM_ALGORITHM_HEADER, SHA256)
            .header(CONTENT_TYPE, content_type)
            .send()
            .await
            .map_err(|error| fault("CreateMultipartUpload", error))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| fault("CreateMultipartUpload body", error))?;
        if !status.is_success() {
            return Err(EngineError::Blob(format!(
                "CreateMultipartUpload of {object_key} answered {status}: {}",
                excerpt(&body)
            )));
        }
        let parsed = CreateMultipartUpload::parse_response(&body)
            .map_err(|error| fault("CreateMultipartUpload answer", error))?;
        Ok(parsed.upload_id().to_string())
    }

    /// A `PUT` URL for one part, signed for the public endpoint with the part's SHA-256 header.
    pub(crate) fn presign_part(
        &self,
        object_key: &str,
        upload_id: &str,
        number: u16,
        size: u64,
        sha256: &Sha256Digest,
    ) -> String {
        let mut action =
            self.public
                .upload_part(Some(&self.credentials), object_key, number, upload_id);
        let headers = action.headers_mut();
        headers.insert(PART_CHECKSUM_HEADER, sha256.to_base64());
        headers.insert(CONTENT_LENGTH, size.to_string());
        action.sign(self.upload_ttl).to_string()
    }

    /// The parts the store holds for the upload, or `None` when it does not know the upload.
    pub(crate) async fn list_parts(
        &self,
        object_key: &str,
        upload_id: &str,
    ) -> Result<Option<Vec<StoredPart>>, EngineError> {
        let mut parts = Vec::new();
        let mut marker = None;
        loop {
            let mut action =
                self.internal
                    .list_parts(Some(&self.credentials), object_key, upload_id);
            if let Some(marker) = marker {
                action.set_part_number_marker(marker);
            }
            let response = self
                .http
                .get(action.sign(SIGNED_FOR))
                .send()
                .await
                .map_err(|error| fault("ListParts", error))?;
            let status = response.status();
            if status == StatusCode::NOT_FOUND {
                return Ok(None);
            }
            let body = response
                .text()
                .await
                .map_err(|error| fault("ListParts body", error))?;
            if !status.is_success() {
                return Err(EngineError::Blob(format!(
                    "ListParts of {object_key} answered {status}: {}",
                    excerpt(&body)
                )));
            }
            let page = ListParts::parse_response(&body)
                .map_err(|error| fault("ListParts answer", error))?;
            parts.extend(page.parts.into_iter().map(|part| StoredPart {
                number: part.number,
                etag: part.etag,
                size: part.size,
            }));
            match page.next_part_number_marker {
                Some(next) => marker = Some(next),
                None => return Ok(Some(parts)),
            }
        }
    }

    pub(crate) async fn complete_multipart(
        &self,
        object_key: &str,
        upload_id: &str,
        body: String,
    ) -> Result<Completion, EngineError> {
        let action = self.internal.complete_multipart_upload(
            Some(&self.credentials),
            object_key,
            upload_id,
            std::iter::empty::<&str>(),
        );
        let response = self
            .http
            .post(action.sign(SIGNED_FOR))
            .body(body)
            .send()
            .await
            .map_err(|error| fault("CompleteMultipartUpload", error))?;
        let status = response.status();
        let answer = response
            .text()
            .await
            .map_err(|error| fault("CompleteMultipartUpload body", error))?;
        if status == StatusCode::NOT_FOUND || answer.contains("<Code>NoSuchUpload</Code>") {
            return Ok(Completion::UnknownUpload);
        }
        // S3 may answer 200 and still report an error in the body.
        if status.is_success() && !answer.contains("<Error>") {
            return Ok(Completion::Completed);
        }
        let code = error_code(&answer);
        if status.is_server_error() || code.is_some_and(|code| TRANSIENT.contains(&code)) {
            return Err(EngineError::Blob(format!(
                "CompleteMultipartUpload of {object_key} answered {status}: {}",
                excerpt(&answer)
            )));
        }
        Ok(Completion::Refused(code.map_or_else(
            || status.as_u16().to_string(),
            str::to_owned,
        )))
    }

    /// Aborts the upload and frees its parts. An upload the store no longer knows is gone.
    pub(crate) async fn abort_multipart(
        &self,
        object_key: &str,
        upload_id: &str,
    ) -> Result<(), EngineError> {
        let action =
            self.internal
                .abort_multipart_upload(Some(&self.credentials), object_key, upload_id);
        let status = self
            .http
            .delete(action.sign(SIGNED_FOR))
            .send()
            .await
            .map_err(|error| fault("AbortMultipartUpload", error))?
            .status();
        if status.is_success() || status == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(EngineError::Blob(format!(
                "AbortMultipartUpload of {object_key} answered {status}"
            )))
        }
    }

    /// Reads the whole object and returns its size and SHA-256, or `None` when it is absent.
    pub(crate) async fn read_digest(
        &self,
        object_key: &str,
    ) -> Result<Option<(u64, Sha256Digest)>, EngineError> {
        let url = self
            .internal
            .get_object(Some(&self.credentials), object_key)
            .sign(self.upload_ttl.max(SIGNED_FOR));
        let mut response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|error| fault("GET for the SHA-256 read", error))?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(EngineError::Blob(format!(
                "GET of object {object_key} for its SHA-256 answered {status}"
            )));
        }
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| fault("reading the object for its SHA-256", error))?
        {
            size += chunk.len() as u64;
            hasher.update(&chunk);
        }
        let digest: [u8; 32] = hasher.finalize().into();
        Ok(Some((size, Sha256Digest::from_bytes(digest))))
    }
}

/// The S3 error codes that say "try again later" rather than "this upload cannot complete".
const TRANSIENT: [&str; 4] = [
    "InternalError",
    "ServiceUnavailable",
    "SlowDown",
    "RequestTimeout",
];

fn error_code(body: &str) -> Option<&str> {
    let start = body.find("<Code>")? + "<Code>".len();
    let end = body[start..].find("</Code>")?;
    Some(&body[start..start + end])
}

fn excerpt(body: &str) -> String {
    body.chars().take(300).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobs::BlobConfig;

    #[test]
    fn a_refusal_reads_its_s3_error_code_and_a_transient_one_is_told_apart() {
        let body =
            "<?xml version=\"1.0\"?><Error><Code>InvalidPart</Code><Message>m</Message></Error>";
        assert_eq!(error_code(body), Some("InvalidPart"));
        assert_eq!(
            error_code("<Error><Message>no code</Message></Error>"),
            None
        );
        assert!(TRANSIENT.contains(&"SlowDown"));
        assert!(!TRANSIENT.contains(&"InvalidPart"));
    }

    #[test]
    fn a_part_url_signs_the_size_and_the_checksum_of_its_part() {
        let config = BlobConfig::new("http://minio:9000", "us-east-1", "bucket", "a", "s")
            .with_public_endpoint("https://s3.example.test");
        let store = ObjectStore::from_config(&config).expect("a valid config");
        let digest = Sha256Digest::from_bytes([7; 32]);
        let url: reqwest::Url = store
            .presign_part("svc/kind/id", "upload-1", 3, 5_242_880, &digest)
            .parse()
            .expect("a URL");
        assert_eq!(url.host_str(), Some("s3.example.test"));
        let query = |name: &str| {
            url.query_pairs()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.into_owned())
        };
        assert_eq!(query("partNumber").as_deref(), Some("3"));
        assert_eq!(query("uploadId").as_deref(), Some("upload-1"));
        let signed = query("X-Amz-SignedHeaders").expect("signed headers");
        for header in [CONTENT_LENGTH, PART_CHECKSUM_HEADER] {
            assert!(
                signed.split(';').any(|signed| signed == header),
                "{header} is signed, got {signed}"
            );
        }
    }
}
