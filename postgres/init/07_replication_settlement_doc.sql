CREATE SCHEMA IF NOT EXISTS sw_replicate;

CREATE TABLE IF NOT EXISTS sw_replicate.replication_settlement_doc_log (
    created_date  timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_amnd_date timestamp NOT NULL,
    status        text NOT NULL,
    details       text,
    count_data    integer NOT NULL
);
