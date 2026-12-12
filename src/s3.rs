//! S3 [`ObjectStore`] over blocking HTTP (`rusty-s3` signing, `ureq` transport).

use std::io::Read;
use std::time::Duration;

use rusty_s3::{Bucket, Credentials, S3Action, UrlStyle};

use crate::store::{CondGet, CondPut, ObjectStore, Stored};
use crate::{StoreError, StoreOperation};

type Response = ureq::http::Response<ureq::Body>;

const SIGN_TTL: Duration = Duration::from_secs(300);

pub struct S3Config {
    /// e.g. `https://s3.us-east-1.amazonaws.com`, or a MinIO endpoint.
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    /// Path-style addressing (`endpoint/bucket/key`); MinIO wants `true`,
    /// AWS virtual-hosted style wants `false`.
    pub path_style: bool,
}

/// Blocking transport budgets. The request deadline covers response headers,
/// body reads, and upload progress. DNS resolution and an already executing
/// transport/TLS call cannot be forcibly cancelled; an in-progress call can
/// overrun the nominal deadline. Uploads check it between bounded chunks.
/// These are whole-request deadlines, not independently reset idle timers.
#[derive(Clone, Debug)]
pub struct S3Options {
    /// Default: 10 seconds, capped to the request deadline.
    pub connect_timeout: Duration,
    /// Default: 60 seconds. Must be positive and below the signing TTL (300 s).
    pub request_timeout: Duration,
    /// Maximum body for both GET and PUT, including application payload objects.
    /// Default: 1 GiB. WalTier intersects its configured budgets with this limit.
    pub max_object_bytes: usize,
}

impl Default for S3Options {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(60),
            max_object_bytes: 1 << 30,
        }
    }
}

pub struct S3Store {
    bucket: Bucket,
    creds: Credentials,
    agent: ureq::Agent,
    namespace: String,
    opts: S3Options,
}

impl S3Store {
    pub fn new(cfg: S3Config) -> Result<Self, StoreError> {
        Self::new_with_options(cfg, S3Options::default())
    }

    pub fn new_with_options(cfg: S3Config, opts: S3Options) -> Result<Self, StoreError> {
        if opts.connect_timeout.is_zero()
            || opts.request_timeout.is_zero()
            || opts.request_timeout >= SIGN_TTL
            || opts.max_object_bytes == 0
            || opts.max_object_bytes > isize::MAX as usize
        {
            return Err(StoreError::new(
                "S3 timeouts/body budget must be positive; request timeout must be below 300 seconds and body budget must fit isize",
            ).not_applied());
        }
        let endpoint: url::Url = cfg
            .endpoint
            .parse()
            .map_err(|e| StoreError::new(format!("bad endpoint: {e}")).not_applied())?;
        let style = if cfg.path_style {
            UrlStyle::Path
        } else {
            UrlStyle::VirtualHost
        };
        let namespace = format!(
            "s3:{}:{}:{}:{}:{}:{}:{}:{}",
            endpoint.as_str().len(),
            endpoint,
            cfg.bucket.len(),
            cfg.bucket,
            cfg.access_key.len(),
            cfg.access_key,
            cfg.region,
            cfg.path_style,
        );
        let bucket = Bucket::new(endpoint, style, cfg.bucket, cfg.region)
            .map_err(|e| StoreError::new(format!("bad bucket config: {e}")).not_applied())?;
        let creds = Credentials::new(cfg.access_key, cfg.secret_key);
        // Use a transport that checks the remaining deadline before writes
        // even on a reused socket. Keep the direct connection behavior of v2.
        let agent = ureq::Agent::config_builder()
            .proxy(None)
            .timeout_connect(Some(opts.connect_timeout.min(opts.request_timeout)))
            .timeout_global(Some(opts.request_timeout))
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into();
        Ok(Self {
            bucket,
            creds,
            namespace,
            agent,
            opts,
        })
    }

    fn signed_url(&self, op: StoreOperation, key: &str) -> Result<url::Url, StoreError> {
        // rusty-s3 joins the encoded key as a URL reference. These forms
        // change the bucket, origin or path instead of naming a literal key.
        if key.is_empty() || key.starts_with('/') || key.split('/').any(|s| matches!(s, "." | ".."))
        {
            return Err(store_error(
                op,
                key,
                None,
                "expected a nonempty relative S3 key without dot segments",
            )
            .not_applied());
        }
        let creds = Some(&self.creds);
        Ok(match op {
            StoreOperation::Get => self.bucket.get_object(creds, key).sign(SIGN_TTL),
            StoreOperation::Put => self.bucket.put_object(creds, key).sign(SIGN_TTL),
            StoreOperation::Delete => self.bucket.delete_object(creds, key).sign(SIGN_TTL),
        })
    }

    fn read_body(&self, key: &str, mut resp: Response) -> Result<Vec<u8>, StoreError> {
        let status = resp.status().as_u16();
        if resp
            .headers()
            .get("Content-Length")
            .and_then(|h| h.to_str().ok())
            .and_then(|n| n.parse::<u64>().ok())
            .is_some_and(|n| n > self.opts.max_object_bytes as u64)
        {
            return Err(store_error(
                StoreOperation::Get,
                key,
                Some(status),
                "body exceeds byte limit",
            ));
        }
        let mut buf = Vec::new();
        resp.body_mut()
            .as_reader()
            .take(self.opts.max_object_bytes as u64 + 1)
            .read_to_end(&mut buf)
            .map_err(|e| store_error(StoreOperation::Get, key, Some(status), e.kind()))?;
        if buf.len() > self.opts.max_object_bytes {
            return Err(store_error(
                StoreOperation::Get,
                key,
                Some(status),
                "body exceeds byte limit",
            ));
        }
        Ok(buf)
    }

    fn send_put(
        &self,
        key: &str,
        etag: Option<Option<&str>>,
        data: &[u8],
    ) -> Result<Response, StoreError> {
        if data.len() > self.opts.max_object_bytes {
            return Err(
                store_error(StoreOperation::Put, key, None, "body exceeds byte limit")
                    .not_applied(),
            );
        }
        let url = self.signed_url(StoreOperation::Put, key)?;
        let mut req = self
            .agent
            .put(url.as_str())
            .header("Content-Length", data.len().to_string());
        if let Some(condition) = etag {
            req = match condition {
                Some(e) => req.header("If-Match", e),
                None => req.header("If-None-Match", "*"),
            };
        }
        req.send(data)
            .map_err(|error| transport_error(StoreOperation::Put, key, error))
    }
}

// Raw client errors can embed the entire pre-signed URL. Keep diagnostics
// useful without copying request data into errors or maintenance reports.
fn transport_error(op: StoreOperation, key: &str, error: ureq::Error) -> StoreError {
    let category = match error {
        ureq::Error::Timeout(_) => "request timed out",
        ureq::Error::HostNotFound => "host not found",
        ureq::Error::Io(e) => return store_error(op, key, None, e.kind()),
        ureq::Error::ConnectionFailed => "connection failed",
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) => "TLS failure",
        ureq::Error::Protocol(_) => "protocol error",
        _ => "HTTP transport error",
    };
    store_error(op, key, None, category)
}

fn store_error(
    op: StoreOperation,
    key: &str,
    status: Option<u16>,
    message: impl std::fmt::Display,
) -> StoreError {
    let error = StoreError::new(format!("{op:?} {key}: {message}")).with_context(op, key, status);
    if op == StoreOperation::Get {
        error.not_applied()
    } else {
        error
    }
}

fn etag_of(op: StoreOperation, key: &str, resp: &Response) -> Result<String, StoreError> {
    resp.headers()
        .get("etag")
        .and_then(|h| h.to_str().ok())
        .filter(|e| !e.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            store_error(
                op,
                key,
                Some(resp.status().as_u16()),
                "response is missing an ETag header",
            )
        })
}

impl ObjectStore for S3Store {
    fn cache_namespace(&self) -> Option<String> {
        Some(self.namespace.clone())
    }
    fn max_object_bytes(&self) -> Option<usize> {
        Some(self.opts.max_object_bytes)
    }

    fn get(&self, key: &str) -> Result<Option<Stored>, StoreError> {
        match self.get_if_changed(key, None)? {
            CondGet::Changed(s) => Ok(Some(s)),
            CondGet::Missing => Ok(None),
            CondGet::NotModified => unreachable!("unconditional 304 is rejected below"),
        }
    }

    fn get_if_changed(&self, key: &str, etag: Option<&str>) -> Result<CondGet, StoreError> {
        let url = self.signed_url(StoreOperation::Get, key)?;
        let mut req = self.agent.get(url.as_str());
        if let Some(etag) = etag {
            req = req.header("If-None-Match", etag);
        }
        let resp = req
            .call()
            .map_err(|error| transport_error(StoreOperation::Get, key, error))?;
        match resp.status().as_u16() {
            304 if etag.is_some() => Ok(CondGet::NotModified),
            304 => Err(store_error(
                StoreOperation::Get,
                key,
                Some(304),
                "unexpected 304 to unconditional GET",
            )),
            404 => Ok(CondGet::Missing),
            200 => Ok(CondGet::Changed(Stored {
                etag: etag_of(StoreOperation::Get, key, &resp)?,
                data: self.read_body(key, resp)?,
            })),
            status => Err(store_error(
                StoreOperation::Get,
                key,
                Some(status),
                format!("unexpected HTTP status {status}"),
            )),
        }
    }

    fn put_if_match(
        &self,
        key: &str,
        etag: Option<&str>,
        data: &[u8],
    ) -> Result<CondPut, StoreError> {
        let resp = self.send_put(key, Some(etag), data)?;
        match resp.status().as_u16() {
            200 => Ok(CondPut::Ok {
                etag: etag_of(StoreOperation::Put, key, &resp)?,
            }),
            // Both statuses reject this conditional attempt. Refresh before retry.
            409 | 412 => Ok(CondPut::PreconditionFailed),
            status => Err(store_error(
                StoreOperation::Put,
                key,
                Some(status),
                format!("unexpected HTTP status {status}"),
            )),
        }
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<String, StoreError> {
        let resp = self.send_put(key, None, data)?;
        if resp.status().as_u16() == 200 {
            etag_of(StoreOperation::Put, key, &resp)
        } else {
            Err(store_error(
                StoreOperation::Put,
                key,
                Some(resp.status().as_u16()),
                format!("unexpected HTTP status {}", resp.status().as_u16()),
            ))
        }
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let url = self.signed_url(StoreOperation::Delete, key)?;
        let resp = self
            .agent
            .delete(url.as_str())
            .call()
            .map_err(|error| transport_error(StoreOperation::Delete, key, error))?;
        match resp.status().as_u16() {
            200..=299 | 404 => Ok(()),
            status => Err(store_error(
                StoreOperation::Delete,
                key,
                Some(status),
                format!("unexpected HTTP status {status}"),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_preserve_bucket_and_key() {
        for path_style in [true, false] {
            let store = S3Store::new(S3Config {
                endpoint: "https://example.org".into(),
                region: "local".into(),
                bucket: "bucket".into(),
                access_key: "test".into(),
                secret_key: "fake".into(),
                path_style,
            })
            .unwrap();
            for op in [
                StoreOperation::Get,
                StoreOperation::Put,
                StoreOperation::Delete,
            ] {
                let url = store.signed_url(op, "a//b c").unwrap();
                let (host, path) = if path_style {
                    ("example.org", "/bucket/a//b%20c")
                } else {
                    ("bucket.example.org", "/a//b%20c")
                };
                assert_eq!(url.host_str(), Some(host));
                assert_eq!(url.path(), path);
                assert!(store.signed_url(op, "a/../b").is_err());
            }
        }
    }
}
