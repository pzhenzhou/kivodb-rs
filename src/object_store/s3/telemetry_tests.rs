//! Check method and response accounting independently of SDK error mapping.
use object_store_client::client::{HttpRequest, HttpRequestBody};

use super::telemetry::TransportMetrics;

#[test]
fn dispatch_counts_http_attempts_and_acknowledged_payload_separately() {
    let metrics = TransportMetrics::default();
    for (method, path, status) in [
        ("GET", "/key?versionId=abc", 404),
        ("GET", "/key?versionId=list-type=2", 429),
        ("GET", "/?prefix=a&list-type=2", 200),
        ("GET", "/?versioning", 200),
        ("HEAD", "/key", 200),
        ("PUT", "/key", 412),
        ("PUT", "/key", 200),
        ("DELETE", "/key", 503),
        ("GET", "/key", 0),
    ] {
        let mut request = HttpRequest::new(HttpRequestBody::from(vec![0; 17]));
        *request.method_mut() = method.parse().unwrap();
        *request.uri_mut() = path.parse().unwrap();
        let attempt = metrics.dispatch(&request);
        attempt.finish((status != 0).then_some(status));
    }
    let s = metrics.sample();
    assert_eq!(
        (s.get, s.list, s.other, s.head, s.put, s.delete),
        (3, 1, 1, 1, 2, 1)
    );
    assert_eq!(
        (s.http_4xx, s.http_429, s.http_5xx, s.transport_errors),
        (3, 1, 1, 1)
    );
    assert_eq!((s.put_attempt_bytes, s.put_success_bytes), (34, 17));
    assert_eq!(s.get_body_bytes, 0);
}

#[test]
fn dropped_and_failed_gets_retain_consumed_bytes_without_double_counting() {
    let metrics = TransportMetrics::default();
    {
        let mut body = metrics.body();
        body.observe(&Ok(bytes::Bytes::from_static(b"first")));
        assert_eq!(metrics.sample().get_body_bytes, 0);
    }
    {
        let mut body = metrics.body();
        body.observe(&Ok(bytes::Bytes::from_static(b"part")));
        body.observe(&Err(object_store_client::Error::NotImplemented {
            operation: "test".into(),
            implementer: "test".into(),
        }));
    }
    assert_eq!(metrics.sample().get_body_bytes, 9);
    assert_eq!(metrics.sample().body_errors, 1);
}
