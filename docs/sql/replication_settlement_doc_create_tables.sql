-- Jalankan setiap blok pada database yang sesuai.
-- Skema sw_replicate dan OWS serta database SQL_REPLICATE harus sudah tersedia.

-- #postgresql (db_rekon_uat)
CREATE TABLE sw_replicate.replication_settlement_doc_log (
    created_date   timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_amnd_date timestamp NOT NULL,
    status         text NOT NULL,
    details        text,
    count_data     integer NOT NULL
);

-- #oracle (FREEPDB1)
CREATE TABLE OWS.DOC (
    DOC__SUMM__ID  NUMBER(19, 0) PRIMARY KEY,
    SOURCE_CHANNEL VARCHAR2(100 CHAR),
    TARGET_CHANNEL VARCHAR2(100 CHAR),
    AMND_DATE      TIMESTAMP(6)
);

CREATE TABLE OWS.TMP_DOC_SYNC (
    DOC__SUMM__ID NUMBER(19, 0) NOT NULL
);

-- #mssql (SQL_REPLICATE)
CREATE TABLE dbo.DOC (
    DOC__SUMM__ID  bigint NULL,
    RET_REF_NUMBER varchar(64) NULL,
    SOURCE_CODE    varchar(100) NULL,
    SOURCE_CHANNEL varchar(100) NULL,
    TARGET_CHANNEL varchar(100) NULL,
    SYNCH_TAG      char(1) NULL,
    AMND_DATE      datetime2(6) NULL
);

SET QUOTED_IDENTIFIER ON;

CREATE UNIQUE INDEX IX_DOC_RET_REF_NUMBER ON dbo.DOC (RET_REF_NUMBER)
WHERE RET_REF_NUMBER IS NOT NULL;

-- DAG membuat dan menghapus tabel sementara #DOC_SYNC per batch.
