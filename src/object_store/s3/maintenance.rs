//! Verified unversioned physical deletion. Transport retries remain disabled.
use std::sync::Arc;

use futures_util::TryStreamExt;
use object_store_client::aws::AwsAuthorizer;
use object_store_client::client::{HttpRequest, HttpRequestBody};
use object_store_client::{ObjectStore, ObjectStoreExt};
use serde::Deserialize;

use super::{S3Store, classify};
use crate::object_store::{
    ListedObject, MaintenanceObjects, ObjectError, ObjectKey, ObjectPage, Presence,
};

#[derive(Deserialize)]
#[serde(rename = "VersioningConfiguration", deny_unknown_fields)]
struct Versioning {
    #[serde(rename = "Status")]
    status: Option<String>,
    #[serde(rename = "MfaDelete")]
    mfa_delete: Option<String>,
    #[serde(rename = "@xmlns")]
    namespace: Option<String>,
}
fn unversioned(bytes: &[u8]) -> Result<(), ObjectError> {
    let value: Versioning = quick_xml::de::from_reader(bytes)
        .map_err(|e| ObjectError::Corruption(format!("bucket versioning response: {e}")))?;
    if value.status.is_some() || value.mfa_delete.is_some() {
        return Err(ObjectError::Unsupported(
            "physical GC requires an unversioned bucket".into(),
        ));
    }
    if value
        .namespace
        .as_deref()
        .is_some_and(|value| value != "http://s3.amazonaws.com/doc/2006-03-01/")
    {
        return Err(ObjectError::Corruption(
            "bucket versioning namespace".into(),
        ));
    }
    // Serde does not validate the root element name. Require that exact element.
    let mut reader = quick_xml::Reader::from_reader(bytes);
    loop {
        match reader
            .read_event()
            .map_err(|e| ObjectError::Corruption(e.to_string()))?
        {
            quick_xml::events::Event::Start(element) | quick_xml::events::Event::Empty(element) => {
                if element.name().as_ref() != b"VersioningConfiguration" {
                    return Err(ObjectError::Corruption("bucket versioning element".into()));
                }
                break;
            }
            quick_xml::events::Event::Decl(_) | quick_xml::events::Event::Comment(_) => {}
            quick_xml::events::Event::Text(text) if text.iter().all(u8::is_ascii_whitespace) => {}
            _ => return Err(ObjectError::Corruption("bucket versioning document".into())),
        }
    }
    Ok(())
}
impl S3Store {
    async fn physical_delete(
        &self,
        path: &object_store_client::path::Path,
    ) -> Result<(), ObjectError> {
        let mut url = url::Url::parse(&self.bucket_url)
            .map_err(|e| ObjectError::Configuration(e.to_string()))?;
        url.set_query(None);
        url.path_segments_mut()
            .map_err(|_| ObjectError::Configuration("S3 bucket URL".into()))?
            .pop_if_empty()
            .extend(path.as_ref().split('/'));
        let credential = self
            .backend
            .credentials()
            .get_credential()
            .await
            .map_err(|error| classify(error, false))?;
        let mut request = HttpRequest::new(HttpRequestBody::empty());
        *request.method_mut() = "DELETE".parse().expect("static HTTP method");
        *request.uri_mut() = url
            .as_str()
            .parse()
            .map_err(|e| ObjectError::Configuration(format!("delete URI: {e}")))?;
        AwsAuthorizer::new(&credential, "s3", &self.region)
            .try_authorize(&mut request, None)
            .map_err(|error| classify(error, false))?;
        // ObjectStoreExt::delete uses the SDK's bulk endpoint. That decoder
        // assumes missing result items succeeded. Use a single-object response
        // with an explicit physical-deletion contract instead.
        let response = self
            .http
            .execute(request)
            .await
            .map_err(|e| ObjectError::OutcomeUnknown(e.to_string()))?;
        let status = response.status().as_u16();
        if response.headers().contains_key("x-amz-version-id")
            || response.headers().contains_key("x-amz-delete-marker")
        {
            return Err(ObjectError::Unsupported("versioned DELETE response".into()));
        }
        let mut stream = response.into_body().bytes_stream();
        let mut bytes = 0usize;
        while let Some(chunk) = stream
            .try_next()
            .await
            .map_err(|e| ObjectError::OutcomeUnknown(e.to_string()))?
        {
            bytes = bytes.saturating_add(chunk.len());
            if bytes > 16384 {
                return Err(ObjectError::OutcomeUnknown("DELETE response limit".into()));
            }
        }
        match status {
            204 if bytes == 0 => Ok(()),
            401 | 403 => Err(ObjectError::Authorization(format!(
                "DELETE status {status}"
            ))),
            409 => Err(ObjectError::Conflict("DELETE status 409".into())),
            412 => Err(ObjectError::PreconditionFailed),
            // An unexpected result never confirms absence. In particular, a
            // 404 might mean a missing bucket and requires an exact later probe.
            _ => Err(ObjectError::OutcomeUnknown(format!(
                "DELETE status {status}"
            ))),
        }
    }

    async fn deletion_presence(
        &self,
        object: &ListedObject,
        deadline: tokio::time::Instant,
    ) -> Result<Presence, ObjectError> {
        let path = self.path(&object.key)?;
        let expected = self.decode_version_tag(&object.version)?;
        if expected.version.is_some() {
            return Err(ObjectError::Unsupported(
                "version-specific physical GC".into(),
            ));
        }
        let head = tokio::time::timeout_at(deadline, self.backend.head(&path))
            .await
            .map_err(|_| ObjectError::Transient("delete probe deadline".into()))?;
        let head = match head {
            Ok(head) => head,
            Err(error) => {
                return match classify(error, false) {
                    ObjectError::NotFound => Ok(Presence::Absent),
                    error => Err(error),
                };
            }
        };
        if head.e_tag.as_ref() != Some(&expected.etag)
            || head.size != object.length
            || head.version.is_some()
        {
            return Err(ObjectError::Conflict("delete immutable identity".into()));
        }
        Ok(Presence::Present)
    }
}

impl MaintenanceObjects for S3Store {
    fn check_delete_capability(
        &self,
    ) -> futures_util::future::BoxFuture<'_, Result<(), ObjectError>> {
        Box::pin(async move {
            tokio::time::timeout(self.limits.timeout, async {
                let _lease = self.acquire(16384).await?;
                let credential = self
                    .backend
                    .credentials()
                    .get_credential()
                    .await
                    .map_err(|error| classify(error, false))?;
                let mut request = HttpRequest::new(HttpRequestBody::empty());
                *request.uri_mut() = self
                    .bucket_url
                    .parse()
                    .map_err(|e| ObjectError::Configuration(format!("bucket URL: {e}")))?;
                AwsAuthorizer::new(&credential, "s3", &self.region)
                    .try_authorize(&mut request, None)
                    .map_err(|error| classify(error, false))?;
                let response = self
                    .http
                    .execute(request)
                    .await
                    .map_err(|e| ObjectError::Transient(e.to_string()))?;
                if !response.status().is_success() {
                    return Err(ObjectError::Unsupported(format!(
                        "bucket versioning status {}",
                        response.status()
                    )));
                }
                let mut stream = response.into_body().bytes_stream();
                let mut body = Vec::new();
                while let Some(bytes) = stream
                    .try_next()
                    .await
                    .map_err(|e| ObjectError::Transient(e.to_string()))?
                {
                    if body.len().saturating_add(bytes.len()) > 16384 {
                        return Err(ObjectError::ResourceExhausted);
                    }
                    body.extend_from_slice(&bytes);
                }
                unversioned(&body)
            })
            .await
            .map_err(|_| ObjectError::Transient("bucket versioning deadline".into()))?
        })
    }

    fn probe(
        &self,
        object: ListedObject,
        deadline: tokio::time::Instant,
    ) -> futures_util::future::BoxFuture<'_, Result<Presence, ObjectError>> {
        Box::pin(async move {
            let _lease = tokio::time::timeout_at(deadline, self.acquire(16384))
                .await
                .map_err(|_| ObjectError::Transient("probe admission deadline".into()))??;
            self.deletion_presence(&object, deadline).await
        })
    }

    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> futures_util::future::BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        Box::pin(async move {
            if limit == 0 || limit > 1000 {
                return Err(ObjectError::InvalidInput("list page limit".into()));
            }
            let boundary = format!("{}/", prefix.as_str());
            if after
                .as_ref()
                .is_some_and(|k| !k.as_str().starts_with(&boundary))
            {
                return Err(ObjectError::InvalidInput(
                    "foreign list continuation".into(),
                ));
            }
            let _lease = self.acquire(1 << 20).await?;
            let path = self.path(&prefix)?;
            let after_path = after.as_ref().map(|key| self.path(key)).transpose()?;
            let mut stream = match &after_path {
                Some(offset) => self.backend.list_with_offset(Some(&path), offset),
                None => self.backend.list(Some(&path)),
            };
            tokio::time::timeout(self.limits.timeout, async {
                let mut objects = Vec::with_capacity(limit);
                while objects.len() < limit {
                    let Some(meta) = stream.try_next().await.map_err(|e| classify(e, false))?
                    else {
                        break;
                    };
                    let full = meta.location.as_ref();
                    let relative = if self.prefix.is_empty() {
                        full
                    } else {
                        full.strip_prefix(&format!("{}/", self.prefix))
                            .ok_or_else(|| ObjectError::Corruption("list scope".into()))?
                    };
                    if !relative.starts_with(&boundary) {
                        continue;
                    }
                    let key = ObjectKey::new(relative)?;
                    if after.as_ref().is_some_and(|a| key.as_str() <= a.as_str())
                        || objects
                            .last()
                            .is_some_and(|a: &ListedObject| key.as_str() <= a.key.as_str())
                    {
                        return Err(ObjectError::Corruption("list order".into()));
                    }
                    objects.push(ListedObject {
                        key,
                        version: self.version_tag(meta.e_tag, meta.version)?,
                        length: meta.size,
                    });
                }
                let after = (objects.len() == limit).then(|| objects.last().unwrap().key.clone());
                Ok(ObjectPage { objects, after })
            })
            .await
            .map_err(|_| ObjectError::Transient("list deadline".into()))?
        })
    }

    fn delete(
        self: Arc<Self>,
        object: ListedObject,
        deadline: tokio::time::Instant,
    ) -> futures_util::future::BoxFuture<'static, Result<(), ObjectError>> {
        Box::pin(async move {
            tokio::time::timeout_at(deadline, self.check_delete_capability())
                .await
                .map_err(|_| ObjectError::Transient("delete capability deadline".into()))??;
            let entered = self.enter()?;
            let (send, receive) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let _entered = entered;
                let result = async {
                    let _request = tokio::time::timeout_at(deadline, self.acquire(16384))
                        .await
                        .map_err(|_| {
                            ObjectError::Transient("delete admission deadline".into())
                        })??;
                    let path = self.path(&object.key)?;
                    if self.deletion_presence(&object, deadline).await? == Presence::Absent {
                        return Ok(());
                    }
                    // The backend has no conditional-delete API. The consumer's
                    // exclusive retirement proof and never-reused key bridge this gap.
                    match tokio::time::timeout_at(
                        deadline.min(tokio::time::Instant::now() + self.limits.timeout),
                        self.physical_delete(&path),
                    )
                    .await
                    {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(error)) => Err(error),
                        Err(_) => Err(ObjectError::OutcomeUnknown("delete deadline".into())),
                    }
                }
                .await;
                let _ = send.send(result);
            });
            receive
                .await
                .map_err(|_| ObjectError::OutcomeUnknown("delete owner lost".into()))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn maintenance_endpoint_matches_sdk_path_and_virtual_host_contracts() {
        use crate::common::config::{ObjectLimits, S3Config};
        use crate::object_store::s3::S3Credentials;
        for (path_style, endpoint, expected) in [
            (
                true,
                "https://example.test",
                "https://example.test/bucket/?versioning",
            ),
            (
                false,
                "https://bucket.example.test",
                "https://bucket.example.test/?versioning",
            ),
        ] {
            let store = S3Store::new(
                &S3Config {
                    bucket: "bucket".into(),
                    region: "region".into(),
                    endpoint: endpoint.into(),
                    force_path_style: path_style,
                    ..S3Config::default()
                },
                ObjectLimits::default(),
                Some(S3Credentials {
                    access_key: "fixture".into(),
                    secret_key: "fixture".into(),
                    token: None,
                }),
            )
            .unwrap();
            assert_eq!(store.bucket_url, expected);
            assert_eq!(store.region, "region");
            store.close().await;
        }
    }

    #[test]
    fn physical_gc_rejects_versioned_suspended_and_malformed_capabilities() {
        unversioned(
            br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>"#,
        )
        .unwrap();
        for status in ["Enabled", "Suspended", "Unexpected", ""] {
            assert!(matches!(unversioned(format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>").as_bytes()), Err(ObjectError::Unsupported(_))));
        }
        for response in [
            b"<Error/>".as_slice(),
            b"",
            b"<VersioningConfiguration><Invalid/></VersioningConfiguration>",
            b"<VersioningConfiguration",
        ] {
            assert!(unversioned(response).is_err());
        }
    }
}
