CREATE TABLE behavior_events (
    event_id BIGINT PRIMARY KEY, "timestamp" TIMESTAMP NOT NULL,
    user_id BIGINT NOT NULL, device_id BIGINT NOT NULL, device_model VARCHAR NOT NULL,
    user_segment VARCHAR NOT NULL, site_id INT NOT NULL, region VARCHAR NOT NULL,
    event_type VARCHAR NOT NULL, {{attributes}}, value DYNAMIC NULL,
    KEY by_time ("timestamp"), KEY by_user (user_id)
) WITH (model = 'hybrid', bloom_keys = 'by_user') CLUSTER BY ("timestamp", event_id)
