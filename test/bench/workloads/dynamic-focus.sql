CREATE TABLE dynamic_events (
    event_id BIGINT NOT NULL PRIMARY KEY,
    "timestamp" TIMESTAMP NOT NULL,
    device_id VARCHAR NOT NULL,
    site_id INT NOT NULL,
    event_name VARCHAR NOT NULL,
    value DYNAMIC NULL,
    KEY by_time ("timestamp"),
    KEY by_device (device_id)
) WITH (
    model = 'hybrid',
    bloom_keys = 'by_device'
) CLUSTER BY ("timestamp", event_id)
