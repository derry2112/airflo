-- Jalankan blok Oracle dan MSSQL secara terpisah pada database pengujian.
-- Gunakan tabel DOC yang sudah ada di device tujuan.
-- Kedua blok menggunakan rentang ID sintetis 8700000000001–8700000200001.
-- RRN yang sudah tersedia dilewati. Jalankan pada tabel kosong untuk mengulang skenario awal.
-- Pastikan checkpoint sukses di device baru lebih lama dari waktu pembuatan data ini.

-- #oracle (FREEPDB1, OWS.DOC)
INSERT INTO OWS.DOC (
    DOC__SUMM__ID, RET_REF_NUMBER, AMND_DATE,
    SOURCE_CHANNEL, TARGET_CHANNEL, TARGET_CODE
)
WITH numbers AS (
    SELECT LEVEL - 1 AS n
    FROM dual
    CONNECT BY LEVEL <= 200001
), samples AS (
    SELECT 8700000000001 + n AS doc_id,
           MOD(MOD(n * 7919, 200001), 5) AS bucket,
           TO_CHAR(MOD(n * 7919, 17), 'FM00') AS suffix
    FROM numbers
)
SELECT s.doc_id, 'SIM-WAY4-' || TO_CHAR(s.doc_id),
       CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE),
       CASE WHEN s.bucket NOT IN (2, 3) THEN 'SIM_SRC_' || s.suffix END,
       CASE WHEN s.bucket NOT IN (1, 3) THEN 'SIM_TGT_' || s.suffix END,
       'SIM_TARGET_' || s.suffix
FROM samples s
WHERE NOT EXISTS (
    SELECT 1 FROM OWS.DOC d
    WHERE d.RET_REF_NUMBER = 'SIM-WAY4-' || TO_CHAR(s.doc_id)
);

COMMIT;


-- #mssql (SQL_REPLICATE, dbo.DOC)
SET QUOTED_IDENTIFIER ON;

;WITH digits AS (
    SELECT n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d(n)
), numbers AS (
    SELECT a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n + 100000*f.n AS n
    FROM digits a CROSS JOIN digits b CROSS JOIN digits c
    CROSS JOIN digits d CROSS JOIN digits e CROSS JOIN digits f
    WHERE f.n <= 2
), samples AS (
    SELECT CAST(8700000000001 AS bigint) + n AS doc_id,
           (n * CAST(7919 AS bigint)) % 200001 % 5 AS bucket,
           RIGHT(CONCAT('0', (n * CAST(7919 AS bigint)) % 17), 2) AS suffix
    FROM numbers
    WHERE n < 200001
)
INSERT INTO dbo.DOC (
    DOC__SUMM__ID, RET_REF_NUMBER, AMND_DATE, SOURCE_CODE,
    SOURCE_CHANNEL, TARGET_CHANNEL, TARGET_CODE, SYNCH_TAG
)
SELECT s.doc_id, CONCAT('SIM-', s.doc_id), GETUTCDATE(), 'fin_credit_adv',
       CASE WHEN s.bucket = 2 THEN CONCAT('SIM_SRC_', s.suffix) END,
       CASE WHEN s.bucket = 1 THEN CONCAT('SIM_TGT_', s.suffix) END,
       CASE WHEN s.bucket = 4 THEN 'SIM_KEEP' END,
       NULL
FROM samples s
WHERE NOT EXISTS (
    SELECT 1 FROM dbo.DOC d WHERE d.RET_REF_NUMBER = CONCAT('SIM-', s.doc_id)
);
