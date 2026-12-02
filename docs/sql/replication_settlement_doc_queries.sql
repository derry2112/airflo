-- Replikasi settlement doc
-- Jalankan hanya blok yang sesuai dengan koneksi database masing-masing.
-- Semua kueri di file ini hanya membaca data.

-- PostgreSQL | database db_rekon_uat
-- Riwayat run dan detail error.
SELECT created_date, last_amnd_date, status, count_data, details
FROM sw_replicate.replication_settlement_doc_log
ORDER BY created_date DESC
LIMIT 10;

-- Checkpoint yang dipakai DAG untuk mulai membaca kandidat.
SELECT COALESCE(
    (
        SELECT last_amnd_date
        FROM sw_replicate.replication_settlement_doc_log
        WHERE status = 'SUCCESS'
        ORDER BY created_date DESC
        LIMIT 1
    ),
    TIMESTAMP '1970-01-01'
) AS checkpoint;


-- Oracle | service FREEPDB1, skema OWS
-- Jumlah dokumen Way4 yang tersedia untuk simulasi.
SELECT COUNT(*) AS way4_simulation_rows
FROM OWS.DOC
WHERE DOC__SUMM__ID BETWEEN 8700000000001 AND 8700000200001
  AND SOURCE_CHANNEL IS NOT NULL;

-- Isi tabel sementara. Biasanya kosong setelah DAG selesai.
SELECT COUNT(*) AS temp_rows
FROM OWS.TMP_DOC_SYNC;

-- Contoh data Way4 untuk ID yang sedang dimuat di tabel sementara.
SELECT d.DOC__SUMM__ID, d.SOURCE_CHANNEL, d.TARGET_CHANNEL, d.AMND_DATE
FROM OWS.DOC d
INNER JOIN OWS.TMP_DOC_SYNC t ON t.DOC__SUMM__ID = d.DOC__SUMM__ID
ORDER BY d.DOC__SUMM__ID
FETCH FIRST 20 ROWS ONLY;

-- Diagnosis "conflicting Way4 rows". Isi bind :doc_summ_id dengan ID dari log.
-- Ambil langsung dari OWS.DOC karena TMP_DOC_SYNC dibersihkan saat run berakhir.
SELECT d.DOC__SUMM__ID, d.RET_REF_NUMBER, d.SOURCE_CHANNEL, d.TARGET_CHANNEL,
       d.TARGET_CODE, d.AMND_DATE
FROM OWS.DOC d
WHERE d.DOC__SUMM__ID = :doc_summ_id
  AND TRIM(d.SOURCE_CHANNEL) IS NOT NULL
  AND TRIM(d.TARGET_CHANNEL) IS NOT NULL
ORDER BY d.AMND_DATE DESC NULLS LAST, d.SOURCE_CHANNEL, d.TARGET_CHANNEL;


-- SQL Server | database SQL_REPLICATE
-- Isi @Checkpoint dengan hasil kueri PostgreSQL. NULL membuat kueri
-- melewati pemeriksaan sampai checkpoint diisi secara eksplisit.
DECLARE @Checkpoint datetime2(6) = NULL;

IF @Checkpoint IS NOT NULL
BEGIN
    SELECT COUNT_BIG(*) AS candidate_rows
    FROM (
        SELECT DISTINCT DOC__SUMM__ID, AMND_DATE, RET_REF_NUMBER
        FROM SQL_REPLICATE.dbo.DOC
        WHERE DOC__SUMM__ID IS NOT NULL
          AND (
              NULLIF(LTRIM(RTRIM(SOURCE_CHANNEL)), '') IS NULL
              OR NULLIF(LTRIM(RTRIM(TARGET_CHANNEL)), '') IS NULL
          )
          AND SOURCE_CODE IN ('AcqWcP--00', 'fin_credit_adv', 'fin_purchase_adv', 'purchase_chb_adv')
          AND AMND_DATE >= @Checkpoint
    ) AS candidates;
END;

-- Verifikasi status data sintetis sebelum dan sesudah trigger.
SELECT
    COUNT_BIG(*) AS simulation_rows,
    COUNT_BIG(CASE WHEN NULLIF(LTRIM(RTRIM(SOURCE_CHANNEL)), '') IS NULL
              OR NULLIF(LTRIM(RTRIM(TARGET_CHANNEL)), '') IS NULL THEN 1 END) AS pending_rows,
    COUNT_BIG(
        CASE WHEN SOURCE_CHANNEL = 'SIM_SRC'
              AND TARGET_CHANNEL = 'SIM_TGT'
              AND SYNCH_TAG = 'Y' THEN 1 END
    ) AS updated_rows
FROM SQL_REPLICATE.dbo.DOC
WHERE DOC__SUMM__ID BETWEEN 8700000000001 AND 8700000200001
  AND SOURCE_CODE = 'fin_credit_adv';

-- #DOC_SYNC dibuat di sesi update SQL Server milik DAG dan dilepas per batch.
-- Untuk memeriksa hasil dari sesi lain, gunakan dbo.DOC seperti kueri di atas.

-- Bandingkan dua baris DOC dari grup DOC__SUMM__ID yang sama.
-- Jalankan blok ini jika tabel sumber sampel tersedia di SQL Server dan
-- memiliki RET_REF_NUMBER. Kedua parameter memakai nomor dari foto.
-- Hasil hanya menampilkan nama kolom yang kosong di baris tidak lengkap.
DECLARE @CompleteRef varchar(64) = '631711425750';
DECLARE @IncompleteRef varchar(64) = '631709255649';

IF @CompleteRef IS NOT NULL AND @IncompleteRef IS NOT NULL
BEGIN
    IF @CompleteRef = @IncompleteRef
        THROW 50001, 'Masukkan dua RET_REF_NUMBER yang berbeda.', 1;

    DECLARE @CompleteRow nvarchar(max);
    DECLARE @IncompleteRow nvarchar(max);
    DECLARE @DocSummId bigint;

    IF (SELECT COUNT_BIG(*) FROM SQL_REPLICATE.dbo.DOC WHERE RET_REF_NUMBER = @CompleteRef) <> 1
        OR (SELECT COUNT_BIG(*) FROM SQL_REPLICATE.dbo.DOC WHERE RET_REF_NUMBER = @IncompleteRef) <> 1
        THROW 50002, 'Masing-masing RET_REF_NUMBER harus cocok dengan satu baris.', 1;

    SELECT @DocSummId = DOC__SUMM__ID
    FROM SQL_REPLICATE.dbo.DOC
    WHERE RET_REF_NUMBER = @CompleteRef;

    IF NOT EXISTS (
        SELECT 1 FROM SQL_REPLICATE.dbo.DOC
        WHERE RET_REF_NUMBER = @IncompleteRef AND DOC__SUMM__ID = @DocSummId
    )
        THROW 50003, 'Kedua baris harus punya DOC__SUMM__ID yang sama dan terisi.', 1;

    SET @CompleteRow = (
        SELECT * FROM SQL_REPLICATE.dbo.DOC WHERE RET_REF_NUMBER = @CompleteRef
        FOR JSON PATH, INCLUDE_NULL_VALUES, WITHOUT_ARRAY_WRAPPER
    );
    SET @IncompleteRow = (
        SELECT * FROM SQL_REPLICATE.dbo.DOC WHERE RET_REF_NUMBER = @IncompleteRef
        FOR JSON PATH, INCLUDE_NULL_VALUES, WITHOUT_ARRAY_WRAPPER
    );

    SELECT complete.[key] AS column_to_review
    FROM OPENJSON(@CompleteRow) AS complete
    INNER JOIN OPENJSON(@IncompleteRow) AS incomplete ON incomplete.[key] = complete.[key]
    WHERE NULLIF(LTRIM(RTRIM(complete.[value])), '') IS NOT NULL
      AND NULLIF(LTRIM(RTRIM(incomplete.[value])), '') IS NULL
    ORDER BY complete.[key];
END;
