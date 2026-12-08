-- Data sintetis untuk menguji update yang tetap berjalan saat ada warning.
-- Jalankan blok Oracle dan MSSQL pada database pengujian masing-masing.
-- Gunakan rentang 8700000300001–8700000300004 yang belum berisi data.
-- AMND_DATE staging harus lebih baru dari checkpoint sukses terakhir.
-- Kasus konflik memerlukan skema Oracle uji yang mengizinkan dua baris
-- dengan DOC__SUMM__ID dan RET_REF_NUMBER yang sama. DDL referensi mengizinkannya.
-- Volume lokal lama bisa masih memiliki constraint unik yang menolak kasus ini.

-- #oracle (OWS)
INSERT ALL
    INTO OWS.DOC (ID, DOC__SUMM__ID, RET_REF_NUMBER, AMND_DATE, SOURCE_CHANNEL, TARGET_CHANNEL)
    VALUES (8700000310001, 8700000300001, 'SIM-WARN-OK', CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE), 'R', 'T')
    INTO OWS.DOC (ID, DOC__SUMM__ID, RET_REF_NUMBER, AMND_DATE, SOURCE_CHANNEL, TARGET_CHANNEL)
    VALUES (8700000310002, 8700000300002, 'SIM-WARN-CONFLICT', CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE), 'R', 'T')
    INTO OWS.DOC (ID, DOC__SUMM__ID, RET_REF_NUMBER, AMND_DATE, SOURCE_CHANNEL, TARGET_CHANNEL)
    VALUES (8700000310003, 8700000300002, 'SIM-WARN-CONFLICT', CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE), 'T', 'R')
SELECT 1 FROM dual;

COMMIT;

-- #mssql (SQL_REPLICATE)
INSERT INTO dbo.DOC (
    ID, DOC__SUMM__ID, RET_REF_NUMBER, AMND_DATE, SOURCE_CODE,
    SOURCE_CHANNEL, TARGET_CHANNEL, SYNCH_TAG
)
VALUES
    (8700000320001, 8700000300001, 'SIM-WARN-OK',       GETUTCDATE(), 'fin_purchase_adv', NULL, NULL, NULL),
    (8700000320002, 8700000300002, 'SIM-WARN-CONFLICT', GETUTCDATE(), 'fin_purchase_adv', NULL, NULL, NULL),
    (8700000320003, 8700000300003, 'SIM-WARN-NO-DONOR', GETUTCDATE(), 'fin_purchase_adv', NULL, NULL, NULL),
    (8700000320004, 8700000300004, NULL,                GETUTCDATE(), 'fin_purchase_adv', NULL, NULL, NULL);

-- Hasil setelah DAG dijalankan, jika keempat kandidat masuk ke run yang sama:
-- 8700000300001: SOURCE_CHANNEL=R, TARGET_CHANNEL=T, SYNCH_TAG=Y.
-- 8700000300002: WAY4_CHANNEL_CONFLICT, kolom staging tetap kosong.
-- 8700000300003: NO_COMPATIBLE_WAY4_DONOR, kolom staging tetap kosong.
-- 8700000300004: MISSING_TARGET_RET_REF_NUMBER, kolom staging tetap kosong.
-- Checkpoint sukses terakhir tetap berlaku karena ada kandidat yang dilewati.
