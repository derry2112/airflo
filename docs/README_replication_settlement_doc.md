# Replikasi settlement doc dari Way4 ke SQL Server

DAG `dag_replication_settlement_doc` menyalin `SOURCE_CHANNEL` dan
`TARGET_CHANNEL` dari Oracle Way4 ke SQL Server, lalu mencatat checkpoint
sukses di PostgreSQL. DAG dijalankan secara manual dan hanya mengizinkan satu
run aktif. [Kode DAG](../dags/payment-and-collection-platform/acquiring/dag_replicate_settlement_doc.py)

## 1. Alur replikasi

1. **Baca checkpoint PostgreSQL.** Airflow membaca timestamp sukses terakhir.
   Jika belum ada, proses dimulai dari `1970-01-01`.
2. **Cari kandidat di SQL Server.** Ambil ID dokumen dengan
   `DOC__SUMM__ID` terisi, minimal satu channel kosong, `SOURCE_CODE` yang
   masuk daftar filter, dan `AMND_DATE` yang memenuhi checkpoint.
3. **Ambil data Way4 di Oracle.** Kosongkan `TMP_DOC_SYNC`, isi dengan daftar
   ID kandidat, lalu join ke `OWS.DOC` untuk mengambil kedua channel.
4. **Update dokumen di SQL Server.** Masukkan channel dari Way4 ke
   `#DOC_SYNC` bersama `RET_REF_NUMBER` milik kandidat SQL Server. Jalankan
   `UPDATE ... JOIN` pada `RET_REF_NUMBER` selama minimal satu channel target masih kosong.
   Isi hanya channel yang kosong dan lengkapi `TARGET_CODE` jika target kosong
   serta sumber terisi, lalu set `SYNCH_TAG = 'Y'`. Baris Way4 harus
   menyediakan setiap channel yang kosong di staging. Nilai Way4 yang terisi
   harus cocok dengan channel staging yang sudah ada.
   Jika kedua channel staging kosong dan tidak ada sumber yang bisa mengisi
   keduanya, satu sumber Way4 yang jelas boleh mengisi channel yang tersedia.
   Setelah diberi `SYNCH_TAG = 'Y'`, baris itu tidak diambil lagi meski satu
   channel masih kosong. Jika tidak ada baris yang bisa mengisi channel, baris Way4 dengan kedua
   channel kosong tetap dapat dipakai untuk mengisi `TARGET_CODE` yang kosong
   jika tersedia dan menandai `SYNCH_TAG = 'Y'`. Channel staging yang sudah
   terisi dipertahankan. Sumber Way4 harus memiliki `DOC__SUMM__ID` dan `RET_REF_NUMBER` yang sama dengan target.
   Kandidat dengan konflik nilai Way4 atau tanpa sumber yang cocok dilewati
   dan dicatat sebagai warning. Kandidat lain tetap diproses. Baris yang
   dilewati dengan tanggal lebih lama dari checkpoint baru perlu ditinjau
   lewat log jika ingin diproses ulang.
5. **Simpan hasil di PostgreSQL.** Jika halaman selesai diproses, simpan
   timestamp kandidat terakhir dari SQL Server beserta jumlah update, termasuk
   nol jika semua kandidat dilewati. Jika batch gagal, gunakan checkpoint sukses sebelumnya saat
   menjalankan ulang.

## 2. Perubahan dari implementasi awal

| Bagian | Versi awal | Versi saat ini |
| --- | --- | --- |
| Pembacaan kandidat | Semua kandidat dibaca sekaligus dan dikirim lewat XCom | Kandidat dibaca **20.000 per halaman** di `sync_doc`, dengan urutan `(AMND_DATE, DOC__SUMM__ID, RET_REF_NUMBER)` |
| Update SQL Server | Pernyataan update dieksekusi untuk setiap baris | Satu `UPDATE ... JOIN` per batch maksimal **5.000 baris**, dengan commit per batch |
| Checkpoint | Bisa maju setelah sebagian batch berhasil dan mengikuti timestamp dari Way4 | Maju setelah semua batch berhasil dan mengikuti timestamp kandidat SQL Server |
| Task Airflow | `get_candidate_doc` mengambil kandidat, `sync_doc` memprosesnya, lalu `save_checkpoint` menyimpan hasil | Nama dan urutan ketiga task tetap sama. `get_candidate_doc` sekarang hanya mengirim checkpoint. `sync_doc` membaca halaman kandidat dan mengirim ringkasan hasil ke `save_checkpoint` |

Halaman pertama menyertakan kandidat yang timestamp-nya sama dengan checkpoint.
Filter kandidat mengambil dokumen dengan minimal satu channel kosong (NULL atau spasi) dan tanpa `SYNCH_TAG = 'Y'`.
Setiap run memproses maksimal 2 halaman atau 40.000 kandidat. Trigger lagi
untuk memproses kandidat yang tersisa.
Setiap batch dikirim ke SQL Server sebagai satu parameter JSON untuk mengisi
`#DOC_SYNC`. Database koneksi MSSQL perlu compatibility level 130 atau lebih
tinggi untuk menjalankan `OPENJSON`.

## 3. Siapkan database dan Airflow

Jalankan dari root repositori.

```bash
bash scripts/init-env.sh
docker compose up -d airflow postgres oracle
docker start airflow-mssql
```

Perintah terakhir memakai kontainer SQL Server lokal yang sudah dibuat
untuk simulasi. Pada instalasi baru, siapkan SQL Server Developer dengan
alias jaringan Docker `mssql` pada jaringan Compose yang sama dengan Airflow.
Kontainer `airflow-mssql` dikelola terpisah dari Compose.

| Database lokal | Objek yang digunakan | Skrip inisialisasi |
| --- | --- | --- |
| PostgreSQL `db_rekon_uat` | `sw_replicate.replication_settlement_doc_log` | [PostgreSQL](../postgres/init/07_replication_settlement_doc.sql) |
| Oracle `FREEPDB1` | `OWS.DOC` dan `OWS.TMP_DOC_SYNC` | [Oracle](../oracle/init/02_replication_settlement_doc.sql) |
| SQL Server `SQL_REPLICATE` | `dbo.DOC` | [SQL Server](../mssql/init/01_replication_settlement_doc.sql) |

Definisi tabel tersedia dalam satu [file CREATE TABLE](sql/replication_settlement_doc_create_tables.sql). Untuk setup dari awal, gunakan skrip inisialisasi pada tabel di atas.

Definisi `DOC` mengikuti nama dan tipe dasar pada foto skema. Panjang teks,
presisi angka, dan nullability masih perlu dicocokkan dengan metadata server.
Definisi lengkap ini dipakai saat `DOC` dibuat dari awal. Skrip init tidak
memigrasikan semua kolom pada tabel `DOC` yang sudah ada.

Untuk volume PostgreSQL atau Oracle yang sudah diinisialisasi tetapi belum
memiliki tabel di atas, terapkan skrip secara manual. Skrip init bawaan
kontainer berjalan saat volume dibuat pertama kali.

```bash
docker exec -i airflow-postgres psql -v ON_ERROR_STOP=1 -U airflow -d db_rekon_uat \
  < postgres/init/07_replication_settlement_doc.sql
docker exec -i airflow-oracle sqlplus -L -s / as sysdba \
  < oracle/init/02_replication_settlement_doc.sql
docker exec -i airflow-mssql sh -c \
  'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b' \
  < mssql/init/01_replication_settlement_doc.sql
```

Hook SQL Server membutuhkan `pyodbc` dan `ODBC Driver 17 for SQL Server`
di kontainer Airflow. Periksa keduanya dengan perintah berikut.

```bash
docker exec airflow-web python -c 'import pyodbc; assert "ODBC Driver 17 for SQL Server" in pyodbc.drivers()'
```

Pada image lokal berbasis Debian yang sudah memiliki repositori paket Microsoft,
Driver 17 dapat dipasang dengan perintah di bawah. Pemasangan ini berlaku untuk
kontainer aktif dan perlu diulangi jika kontainer dibuat ulang.

```bash
docker exec -u 0 airflow-web sh -c \
  'apt-get update && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql17'
```

## 4. Periksa koneksi Airflow

Buka [Airflow UI](http://localhost:8080), login sebagai `admin`, lalu periksa
koneksi di **Admin → Connections**. Untuk mengambil password UI lokal, gunakan
`docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`.

| Connection ID | Tipe | Host dan port | Database atau service |
| --- | --- | --- | --- |
| `db_rekon_uat` | Postgres | `postgres:5432` | `db_rekon_uat`, melalui konfigurasi Compose |
| `db-oracle-way4-uat` | Oracle | `oracle:1521` | Login `OWS`, Extra `{"service_name":"FREEPDB1"}` |
| `db-mssql-stagging-doc` | Microsoft SQL Server | `mssql:1433` | Schema `SQL_REPLICATE`, Extra `{}` untuk login dan password langsung |

Isi kredensial database dari konfigurasi lingkungan yang dipakai. Gunakan
ejaan `stagging` pada Connection ID SQL Server. Login Oracle harus bisa
membaca `OWS.DOC` serta mengisi dan melakukan `TRUNCATE` pada
`TMP_DOC_SYNC` di skema saat ini.

## 5. Siapkan kandidat dan trigger

1. Pastikan baris target di `SQL_REPLICATE.dbo.DOC` memiliki
   `DOC__SUMM__ID`, `RET_REF_NUMBER` unik dan terisi, minimal satu channel kosong,
   dan `AMND_DATE` minimal sama
   dengan checkpoint sukses terakhir. Run pertama memakai tanggal
   `1970-01-01` jika belum ada checkpoint sukses.
2. Pastikan `SOURCE_CODE` bernilai `AcqWcP--00`, `fin_credit_adv`,
   `fin_purchase_adv`, atau `purchase_chb_adv`.
3. Pastikan ID tersebut tersedia di `OWS.DOC` dan
   `SOURCE_CHANNEL` di Oracle berisi nilai. Gunakan data sintetis untuk
   pengujian lokal.
4. Buka [DAG di Airflow](http://localhost:8080/dags/dag_replication_settlement_doc),
   aktifkan DAG jika sedang paused, lalu klik **Trigger DAG**. Pantau
   ketiga task lewat **Grid**.

Untuk simulasi ulang yang sama, ID sintetis berada di rentang
`8700000000001` sampai `8700000200001`. Siapkan ulang hanya baris sintetis
di rentang itu. Kosongkan kembali channel dan tag hasil update di SQL Server,
atur `AMND_DATE` kedua database ke timestamp yang lebih baru dari checkpoint
sukses terakhir, dan pertahankan nilai channel sumber di Oracle. Trigger
setelah perubahan kedua database selesai dan saat tidak ada run aktif.

## 6. Verifikasi hasil

Kueri pemeriksaan untuk semua tabel yang dipakai DAG tersedia di
[file SQL verifikasi](sql/replication_settlement_doc_queries.sql). Jalankan
setiap blok pada koneksi database yang sesuai.

Di log `sync_doc`, periksa `CANDIDATE_PAGE`, `WAY4_DOC_COUNT`,
`BATCH_UPDATE_ROWCOUNT`, dan `SYNC_FINISHED`. Untuk 200.001 kandidat sintetis
dengan satu baris per ID, hasil yang diharapkan adalah **11 halaman dan 41 batch
dalam 6 run**. Lima run pertama memproses masing-masing 40.000 kandidat dan
run terakhir memproses 1 kandidat. Periksa `SYNC_FINISHED` di setiap run.

Jalankan di SQL Server untuk menghitung data simulasi yang sudah diproses.

```sql
SELECT COUNT_BIG(*) AS updated_rows
FROM SQL_REPLICATE.dbo.DOC
WHERE DOC__SUMM__ID BETWEEN 8700000000001 AND 8700000200001
  AND SOURCE_CHANNEL = 'SIM_SRC'
  AND TARGET_CHANNEL = 'SIM_TGT'
  AND SYNCH_TAG = 'Y';
```

Jalankan di PostgreSQL untuk melihat checkpoint.

```sql
SELECT created_date, last_amnd_date, status, count_data, details
FROM sw_replicate.replication_settlement_doc_log
ORDER BY created_date DESC
LIMIT 5;
```

## 7. Jika run gagal atau timeout

- Buka log task yang gagal. Kandidat yang tidak ditemukan di Way4 atau
  tidak memenuhi aturan pemilihan sumber menggagalkan run. Periksa data sumber
  sebelum trigger ulang.
- Jika batch gagal, DAG berhenti dan checkpoint sukses terakhir tetap berlaku.
  Batch yang sudah commit tetap tersimpan. Saat trigger ulang, filter kandidat melewati baris yang sudah berhasil diisi.
  Entri `FAILED` di PostgreSQL dipakai untuk diagnosis.
- Kode menetapkan batas DAG run **10 menit**, batas eksekusi task **15 menit**
  dan **0 retry**. Untuk run yang lambat, bandingkan waktu baca kandidat,
  pengambilan Way4, dan batch update. Periksa execution plan, blocking, serta
  indeks `RET_REF_NUMBER` di tabel target SQL Server. Indeks pada `#DOC_SYNC`
  dibuat oleh DAG di setiap batch.
