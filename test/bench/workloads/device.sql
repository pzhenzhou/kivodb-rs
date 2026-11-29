CREATE TABLE device_events (
    event_id BIGINT PRIMARY KEY, "timestamp" TIMESTAMP NOT NULL,
    device_id BIGINT NOT NULL, device_model VARCHAR NOT NULL, site_id INT NOT NULL,
    is_fault BOOLEAN NOT NULL, fault_code VARCHAR, value DYNAMIC NULL,
    KEY by_time ("timestamp")
) WITH (model = 'hybrid') CLUSTER BY ("timestamp", event_id)
