ALTER TABLE service_engine.blob
    ADD COLUMN upload_id text,
    ADD COLUMN part_bytes bigint,
    ADD COLUMN part_sha256 bytea;
