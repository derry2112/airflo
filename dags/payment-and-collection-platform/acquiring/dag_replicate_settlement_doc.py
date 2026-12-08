import logging, os, sys
import json
from pathlib import Path
from contextlib import closing
from datetime import datetime, timezone, timedelta
from dags.utils.models.airflow_constant import Owner, RecordEstimate, StorageEstimate, TimeEstimate
from dags.utils.telemetry.tracing import tracer
from dags.utils.callback import Callback
from dags.utils.oracle import OracleEtlHook
from dags.utils.mssql import MSSQLHook
from dags.utils.postgres import PostgresEtlHook
from airflow.sdk import dag, task

_project_root = str(Path(__file__).resolve().parents[3])
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

way4_conn = OracleEtlHook()
stagging_conn = MSSQLHook()
rekon_conn = PostgresEtlHook()

config = {
    'workflow_name': 'dag_replication_settlement_doc',
    'owner': Owner.PAYMENT_AND_COLLECTION_PLATFORM,
    'tags': ['data_payment', 'acquiring', 'core'],
    'email_list': [],
    'way4_db': 'db-oracle-way4-uat',
    'stagging_db': 'db-mssql-stagging-doc',
    'rekon_db': 'db_rekon_uat'

}
FILE_PATH = os.path.dirname(os.path.realpath(__file__))
workflow_name = config['workflow_name']
dag_name = workflow_name
callback = Callback(email_list=config['email_list'])
user_cron = None
job_type = 'data'
job_operation = 'replication_settlement_doc'
dynamic_tags = list(dict.fromkeys([
    *config['tags'],
    f'job:{job_type}',
    f'job:{job_type}: {job_operation}',
    f'owner:{config['owner']}',
    f"{TimeEstimate.BETWEEN_2M_5M}",
    f"{StorageEstimate.BELOW_1GB}",
    f"{RecordEstimate.BELOW_1K}",
]))

default_args = {
    'owner': config['owner'],
    'on_failure_callback': callback.task_failure_alert,
    'retries': 0,
    'retry_delay': timedelta(minutes=1),
    'priority_weight': 10,
    'execution_timeout': timedelta(minutes=15),
}

@dag(
    dag_id=workflow_name,
    schedule=user_cron,
    default_args=default_args,
    catchup=False,
    dagrun_timeout=timedelta(minutes=10),
    tags=dynamic_tags,
    max_active_runs=1,
    on_success_callback=callback.dag_success_alert,
)

def dag_replication_settlement_doc():

    def _oracle(sql, params=None, *, fetch=False, one=False):
        connection_id = config['way4_db']

        with closing(way4_conn.__setconnection_cursor__(connection_id=connection_id)) as conn, closing(conn.cursor()) as cursor:
            try:
                cursor.execute(sql, params)
                if fetch:
                    if one:
                        row = cursor.fetchone()
                        result = tuple(row) if row else None
                    else:
                        result = [tuple(r) for r in cursor.fetchall()]
                else:
                    result = cursor.rowcount
                return result
            except Exception:
                raise

    def _mssql(sql, params=None, *, fetch=False, one=False, many=False):
        connection_id = config['stagging_db']
        with closing(stagging_conn.__setconnection_cursor__(connection_id=connection_id)) as conn, closing(conn.cursor()) as cursor:
            try:
                logging.info("CURSOR_CLASS=%s", cursor.__class__)
                if many:
                    cursor.fast_executemany = True
                    cursor.executemany(sql, params)
                else:
                    cursor.execute(sql, params)
                if fetch:
                    if one:
                        row = cursor.fetchone()
                        result = tuple(row) if row else None
                    else:
                        result = [tuple(r) for r in cursor.fetchall()]
                else:
                    result = cursor.rowcount
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise


    def _pg(sql, params=None, *, fetch=False, one=False):
        connection_id = config['rekon_db']
        with closing(rekon_conn.__setconnection_cursor__(connection_id=connection_id)) as conn, closing(conn.cursor()) as cursor:
            try:
                cursor.execute(sql, params)
                result = (cursor.fetchone()
                    if one
                    else cursor.fetchall()
                ) if fetch else cursor.rowcount
                conn.commit()
                return result
            except Exception:
                conn.rollback()
                raise

    # def _get_last_amnd_date():
    #     result = _pg(""" SELECT last_amnd_date FROM sw_replicate.replication_settlement_doc_log ORDER BY created_date DESC LIMIT 1 """, fetch=True, one=True)
    #     last_amnd_date = (result[0] if result and result[0] else datetime(1970, 1, 1))
    #     logging.info("LAST_AMND_DATE=%s", last_amnd_date)
    #     return last_amnd_date

    def _get_last_amnd_date():
        result = _pg(
            """
            SELECT last_amnd_date
            FROM sw_replicate.replication_settlement_doc_log
            WHERE status = 'SUCCESS'
            ORDER BY created_date DESC
            LIMIT 1
            """,
            fetch=True, one=True,
        )
        last_amnd_date = result[0] if result and result[0] else datetime(1970, 1, 1)
        logging.info("LAST_AMND_DATE=%s", last_amnd_date)
        return last_amnd_date

    # def _get_candidate_doc(last_amnd_date):
    #     rows = _mssql(""" SELECT DOC__SUMM__ID FROM SQL_REPLICATE.dbo.DOC WHERE SOURCE_CODE IN ('AcqWcP--00', 'fin_credit_adv', 'fin_purchase_adv', 'purchase_chb_adv') AND DOC__SUMM__ID IS NOT NULL AND (TARGET_CHANNEL IS NULL OR TARGET_CHANNEL = '') AND AMND_DATE > ? """,
    #         [last_amnd_date], fetch=True
    #     )
    #     result = [
    #         {
    #             "doc_summ_id": str(row[0]) if row[0] is not None else None,
    #             "source_channel": row[1],
    #             "target_channel": row[2],
    #             "amnd_date": row[3].isoformat() if row[3] else None,
    #         }
    #         for row in rows
    #     ]
    #     logging.info("CANDIDATE_DOC_COUNT=%s", len(result))
    #     if result:
    #         logging.info("ROW_TYPE=%s", type(result[0]))
    #
    #     return result

    def _get_candidate_doc(last_amnd_date, last_doc_id, last_ref_number, page_size):
        # Revisit the checkpoint timestamp on restart. Already updated rows have
        # a source channel, so pending rows at that timestamp are still eligible.
        if last_doc_id is None:
            position_filter = "AMND_DATE >= ?"
            position_params = [last_amnd_date]
        else:
            reference_filter = "RET_REF_NUMBER IS NOT NULL" if last_ref_number is None else "RET_REF_NUMBER > ?"
            position_filter = f"""
                (AMND_DATE > ? OR (
                    AMND_DATE = ? AND (
                        DOC__SUMM__ID > ? OR (DOC__SUMM__ID = ? AND {reference_filter})
                    )
                ))
            """
            position_params = [last_amnd_date, last_amnd_date, last_doc_id, last_doc_id]
            if last_ref_number is not None:
                position_params.append(last_ref_number)

        return _mssql(
            f"""
            SELECT DISTINCT TOP (?) DOC__SUMM__ID, AMND_DATE, RET_REF_NUMBER,
                SOURCE_CHANNEL, TARGET_CHANNEL
            FROM SQL_REPLICATE.dbo.DOC
            WHERE DOC__SUMM__ID IS NOT NULL
              AND (SYNCH_TAG IS NULL OR SYNCH_TAG <> 'Y')
              AND (
                  NULLIF(LTRIM(RTRIM(SOURCE_CHANNEL)), '') IS NULL
                  OR NULLIF(LTRIM(RTRIM(TARGET_CHANNEL)), '') IS NULL
              )
              AND SOURCE_CODE IN ('AcqWcP--00', 'fin_credit_adv', 'fin_purchase_adv', 'purchase_chb_adv')
              AND {position_filter}
            ORDER BY AMND_DATE, DOC__SUMM__ID, RET_REF_NUMBER
            """,
            [page_size, *position_params], fetch=True,
        )

    def _truncate_oracle_temp():
        logging.info("TRUNCATE_TMP_DOC_SYNC")
        _oracle(""" TRUNCATE TABLE TMP_DOC_SYNC """)

    def _fill_oracle_temp(doc_summ_ids):
        connection_id = config["way4_db"]
        with closing(way4_conn.__setconnection_cursor__(connection_id=connection_id)) as conn, closing(conn.cursor()) as cursor:
            try:
                rows = [(doc_id,) for doc_id in doc_summ_ids]
                cursor.executemany(""" INSERT INTO TMP_DOC_SYNC (DOC__SUMM__ID) VALUES (:1) """, rows)
                conn.commit()
                logging.info("TEMP_DOC_SYNC_INSERTED=%s", len(rows))
            except Exception:
                conn.rollback()
                raise

    # def _get_way4_doc():
    #     rows = _oracle(""" SELECT d.DOC__SUMM__ID, d.SOURCE_CHANNEL, d.TARGET_CHANNEL, d.AMND_DATE FROM OWS.DOC d INNER JOIN TMP_DOC_SYNC t ON t.DOC__SUMM__ID = d.DOC__SUMM__ID """, fetch=True)
    #     logging.info("WAY4_DOC_COUNT=%s", len(rows))
    #     return rows

    def _get_way4_doc():
        rows = _oracle(
            """
            SELECT d.DOC__SUMM__ID, d.SOURCE_CHANNEL, d.TARGET_CHANNEL, d.TARGET_CODE,
                d.RET_REF_NUMBER
            FROM OWS.DOC d
            INNER JOIN TMP_DOC_SYNC t ON t.DOC__SUMM__ID = d.DOC__SUMM__ID
            """,
            fetch=True,
        )
        logging.info("WAY4_DOC_COUNT=%s", len(rows))
        return rows

    # def _update_staging_doc(update_rows):
    #     rowcount = _mssql(""" UPDATE SQL_REPLICATE.dbo.DOC SET SOURCE_CHANNEL = ?, TARGET_CHANNEL = ?, SYNCH_TAG = 'Y' WHERE DOC__SUMM__ID = ? AND (TARGET_CHANNEL IS NULL OR TARGET_CHANNEL = '') """, update_rows, many=True)
    #     logging.info("BATCH_UPDATE_ROWCOUNT=%s", rowcount)
    #     return rowcount

    def _update_staging_doc(update_rows):
        connection_id = config["stagging_db"]
        rows = list(dict.fromkeys(update_rows))
        payload = json.dumps(rows, separators=(",", ":"), default=str)
        with closing(stagging_conn.__setconnection_cursor__(connection_id=connection_id)) as conn, closing(conn.cursor()) as cursor:
            try:
                cursor.execute(
                    """
                    SELECT TOP (0) DOC__SUMM__ID, SOURCE_CHANNEL, TARGET_CHANNEL, TARGET_CODE, RET_REF_NUMBER
                    INTO #TMP_DOC_SYNC
                    FROM SQL_REPLICATE.dbo.DOC
                    """
                )
                cursor.execute(
                    """
                    INSERT INTO #TMP_DOC_SYNC (DOC__SUMM__ID, SOURCE_CHANNEL, TARGET_CHANNEL, TARGET_CODE, RET_REF_NUMBER)
                    SELECT DOC__SUMM__ID, SOURCE_CHANNEL, TARGET_CHANNEL, TARGET_CODE, RET_REF_NUMBER
                    FROM OPENJSON(CAST(? AS nvarchar(max)))
                    WITH (
                        SOURCE_CHANNEL nvarchar(max) '$[0]',
                        TARGET_CHANNEL nvarchar(max) '$[1]',
                        TARGET_CODE nvarchar(max) '$[2]',
                        RET_REF_NUMBER nvarchar(max) '$[3]',
                        DOC__SUMM__ID nvarchar(max) '$[4]'
                    )
                    """,
                    (payload,),
                )
                cursor.execute(
                    "CREATE UNIQUE CLUSTERED INDEX IX_TMP_DOC_SYNC_TARGET "
                    "ON #TMP_DOC_SYNC (DOC__SUMM__ID, RET_REF_NUMBER)"
                )
                cursor.execute(
                    """
                    SELECT TOP (0) DOC__SUMM__ID,
                        SOURCE_CHANNEL AS OLD_SOURCE_CHANNEL, TARGET_CHANNEL AS OLD_TARGET_CHANNEL,
                        SOURCE_CHANNEL, TARGET_CHANNEL
                    INTO #TMP_DOC_SYNC_RESULT
                    FROM SQL_REPLICATE.dbo.DOC
                    """
                )
                cursor.execute(
                    """
                    UPDATE target
                    SET SOURCE_CHANNEL = CASE
                            WHEN NULLIF(LTRIM(RTRIM(target.SOURCE_CHANNEL)), '') IS NULL
                                THEN source.SOURCE_CHANNEL
                            ELSE target.SOURCE_CHANNEL
                        END,
                        TARGET_CHANNEL = CASE
                            WHEN NULLIF(LTRIM(RTRIM(target.TARGET_CHANNEL)), '') IS NULL
                                THEN source.TARGET_CHANNEL
                            ELSE target.TARGET_CHANNEL
                        END,
                        TARGET_CODE = CASE
                            WHEN NULLIF(LTRIM(RTRIM(target.TARGET_CODE)), '') IS NULL
                             AND NULLIF(LTRIM(RTRIM(source.TARGET_CODE)), '') IS NOT NULL
                                THEN source.TARGET_CODE
                            ELSE target.TARGET_CODE
                        END,
                        SYNCH_TAG = 'Y'
                    OUTPUT inserted.DOC__SUMM__ID, deleted.SOURCE_CHANNEL, deleted.TARGET_CHANNEL,
                        inserted.SOURCE_CHANNEL, inserted.TARGET_CHANNEL
                    INTO #TMP_DOC_SYNC_RESULT (
                        DOC__SUMM__ID, OLD_SOURCE_CHANNEL, OLD_TARGET_CHANNEL, SOURCE_CHANNEL, TARGET_CHANNEL
                    )
                    FROM SQL_REPLICATE.dbo.DOC AS target
                    INNER JOIN #TMP_DOC_SYNC AS source
                        ON source.DOC__SUMM__ID = target.DOC__SUMM__ID
                       AND source.RET_REF_NUMBER = target.RET_REF_NUMBER
                    WHERE (
                          NULLIF(LTRIM(RTRIM(target.SOURCE_CHANNEL)), '') IS NULL
                          OR NULLIF(LTRIM(RTRIM(target.TARGET_CHANNEL)), '') IS NULL
                      )
                      AND (target.SYNCH_TAG IS NULL OR target.SYNCH_TAG <> 'Y')
                      AND target.SOURCE_CODE IN ('AcqWcP--00', 'fin_credit_adv', 'fin_purchase_adv', 'purchase_chb_adv')
                    """
                )
                cursor.execute(
                    """
                    SELECT DOC__SUMM__ID, COUNT_BIG(*),
                        COUNT_BIG(CASE
                            WHEN NULLIF(LTRIM(RTRIM(OLD_SOURCE_CHANNEL)), '') IS NULL
                             AND NULLIF(LTRIM(RTRIM(SOURCE_CHANNEL)), '') IS NOT NULL
                            THEN 1
                        END),
                        COUNT_BIG(CASE
                            WHEN NULLIF(LTRIM(RTRIM(OLD_TARGET_CHANNEL)), '') IS NULL
                             AND NULLIF(LTRIM(RTRIM(TARGET_CHANNEL)), '') IS NOT NULL
                            THEN 1
                        END),
                        COUNT_BIG(CASE
                            WHEN NULLIF(LTRIM(RTRIM(SOURCE_CHANNEL)), '') IS NULL
                             AND NULLIF(LTRIM(RTRIM(TARGET_CHANNEL)), '') IS NULL
                            THEN 1
                        END)
                    FROM #TMP_DOC_SYNC_RESULT
                    GROUP BY DOC__SUMM__ID
                    """
                )
                counts_by_doc = cursor.fetchall()
                rowcount = sum(row[1] for row in counts_by_doc)
                if rowcount != len(rows):
                    raise RuntimeError(f"Expected {len(rows)} SQL Server updates, got {rowcount}")
                cursor.execute("DROP TABLE #TMP_DOC_SYNC")
                cursor.execute("DROP TABLE #TMP_DOC_SYNC_RESULT")
                conn.commit()
            except Exception:
                conn.rollback()
                raise
        logging.info("BATCH_UPDATE_ROWCOUNT=%s", rowcount)
        for doc_id, updated, source_updated, target_updated, both_channels_empty in counts_by_doc:
            logging.info(
                "BATCH_DOC_SYNC DOC__SUMM__ID=%s UPDATED_ROWS=%s "
                "SOURCE_CHANNEL_UPDATED=%s TARGET_CHANNEL_UPDATED=%s BOTH_CHANNELS_STILL_EMPTY=%s",
                doc_id, updated, source_updated, target_updated, both_channels_empty,
            )
        return rowcount

    def _save_last_amnd_date(amnd_date, count_data = 0):
        logging.info("SAVE_CHECKPOINT LAST_AMND_DATE=%s COUNT_DATA=%s", amnd_date, count_data)
        return _pg(""" INSERT INTO sw_replicate.replication_settlement_doc_log (last_amnd_date, status, details, count_data) VALUES (%s, %s, %s, %s)""",
            [
                amnd_date,
                'SUCCESS',
                None,
                count_data
            ]
        )

    def _save_error_log(details):
        logging.exception("REPLICATION_SETTLEMENT_DOC_FAILED=%s", details)
        return _pg(""" INSERT INTO sw_replicate.replication_settlement_doc_log (last_amnd_date, status, details, count_data) VALUES (%s, %s, %s, %s) """,
            [
                datetime(1970, 1, 1),
                'FAILED',
                details,
                0,
            ]
        )

    # @task
    # @tracer.start_as_current_span(f"{dag_name}_task_unprocess")
    # def get_candidate_doc():
    #     last_amnd_date = _get_last_amnd_date()
    #     return _get_candidate_doc(last_amnd_date)

    @task
    @tracer.start_as_current_span(f"{dag_name}_task_unprocess")
    def get_candidate_doc():
        return _get_last_amnd_date().isoformat()

    # @task
    # @tracer.start_as_current_span(f"{dag_name}_task_processed")
    # def sync_doc(rows):
    #     try:
    #         logging.info("START_SYNC_DOC ROW_COUNT=%s", len(rows) if rows else 0)
    #         if not rows:
    #             return None
    #
    #         doc_summ_ids = [int(row["doc_summ_id"]) for row in rows if row["doc_summ_id"]]
    #         logging.info("DOC_SUMM_ID_COUNT=%s", len(doc_summ_ids))
    #         _truncate_oracle_temp()
    #         _fill_oracle_temp(doc_summ_ids)
    #         way4_docs = _get_way4_doc()
    #
    #         if not way4_docs:
    #             logging.info("NO_WAY4_DOC_FOUND")
    #             return None
    #
    #         max_amnd_date = None
    #         update_rows = []
    #
    #         for doc in way4_docs:
    #             try:
    #                 doc_summ_id = doc[0]
    #                 source_channel = doc[1]
    #                 target_channel = doc[2]
    #                 amnd_date = doc[3]
    #                 update_rows.append((source_channel, target_channel, doc_summ_id))
    #                 if max_amnd_date is None or amnd_date > max_amnd_date:
    #                     max_amnd_date = amnd_date
    #             except Exception as exc:
    #                 logging.exception("FAILED_PREPARE_DOC_SUMM_ID=%s ERROR=%s", doc[0] if doc else None, str(exc))
    #
    #         if not update_rows:
    #             logging.info("NO_UPDATE_ROWS")
    #             return None
    #         logging.info("TOTAL_UPDATE_ROWS=%s", len(update_rows))
    #
    #         BATCH_SIZE = 5000
    #         success_count = 0
    #         error_count = 0
    #
    #         for i in range(0, len(update_rows), BATCH_SIZE):
    #             batch = update_rows[i:i + BATCH_SIZE]
    #
    #             try:
    #                 updated = _update_staging_doc(batch)
    #                 success_count += len(batch)
    #                 logging.info("BATCH %s-%s UPDATED=%s", i + 1, i + len(batch), updated)
    #             except Exception as exc:
    #                 error_count += len(batch)
    #                 logging.exception("BATCH_FAILED START=%s END=%s COUNT=%s", i + 1, i + len(batch), len(batch))
    #                 try:
    #                     _save_error_log(
    #                         f"BATCH_START={i+1}, "
    #                         f"BATCH_END={i+len(batch)}, "
    #                         f"COUNT={len(batch)}, "
    #                         f"ERROR={str(exc)}"
    #                     )
    #
    #                 except Exception:
    #                     logging.exception("FAILED_SAVE_ERROR_LOG")
    #                 continue
    #
    #         logging.info("SYNC_FINISHED SUCCESS=%s FAILED=%s", success_count, error_count)
    #         if success_count == 0:
    #             return None
    #         return {"last_amnd_date": (max_amnd_date.isoformat() if max_amnd_date else None), "count_data": success_count}
    #     finally:
    #         try:
    #             _truncate_oracle_temp()
    #         except Exception:
    #             logging.exception("FAILED_TRUNCATE_TMP_DOC_SYNC")

    @task
    @tracer.start_as_current_span(f"{dag_name}_task_processed")
    def sync_doc(checkpoint):
        page_size = 20000
        max_pages_per_run = 2
        batch_size = 5000
        last_amnd_date = datetime.fromisoformat(checkpoint)
        last_doc_id = None
        last_ref_number = None
        updated_count = 0
        ambiguous_count = 0
        missing_ref_count = 0
        no_donor_count = 0
        page_number = 0

        try:
            for _ in range(max_pages_per_run):
                page = _get_candidate_doc(last_amnd_date, last_doc_id, last_ref_number, page_size)
                if not page:
                    break
                page_number += 1
                doc_ids = list(dict.fromkeys(row[0] for row in page))
                logging.info("CANDIDATE_PAGE=%s ROW_COUNT=%s", page_number, len(page))
                _truncate_oracle_temp()
                _fill_oracle_temp(doc_ids)
                way4_docs = _get_way4_doc()

                way4_by_key = {}
                for doc_id, source_channel, target_channel, target_code, way4_ref in way4_docs:
                    way4_ref = str(way4_ref).strip() if way4_ref is not None else ""
                    if not way4_ref:
                        continue
                    way4_by_key.setdefault((doc_id, way4_ref), set()).add((
                        (source_channel or "").strip(),
                        (target_channel or "").strip(),
                        target_code if target_code and target_code.strip() else None,
                    ))

                updates = []
                for doc_id, _, ref_number, staging_source, staging_target in page:
                    # Sebelum perubahan RRN:
                    # if ref_number is None or not str(ref_number).strip():
                    #     raise RuntimeError(f"Page {page_number}: candidate {doc_id} lacks a target RET_REF_NUMBER")
                    target_ref = str(ref_number).strip() if ref_number is not None else ""
                    if not target_ref:
                        missing_ref_count += 1
                        logging.warning(
                            "MISSING_TARGET_RET_REF_NUMBER PAGE=%s DOC__SUMM__ID=%s",
                            page_number, doc_id,
                        )
                        continue
                    choices = way4_by_key.get((doc_id, target_ref), ())
                    staging_source = (staging_source or "").strip()
                    staging_target = (staging_target or "").strip()
                    # Sebelum perubahan RRN:
                    # compatible = [
                    #     row for row in choices
                    #     if (not staging_source or row[0].strip() == staging_source)
                    #     and (not staging_target or row[1].strip() == staging_target)
                    # ]
                    # exact_ref = [row for row in compatible if row[3] == str(ref_number).strip()]
                    # donors = {row[:3] for row in exact_ref or compatible}
                    donors = {
                        (staging_source or source, staging_target or target, code)
                        for source, target, code in choices
                        if (source == staging_source or not source or not staging_source)
                        and (target == staging_target or not target or not staging_target)
                        and (staging_source or source)
                        and (staging_target or target)
                    }
                    if not donors and not staging_source and not staging_target:
                        donors = {
                            (source or None, target or None, code)
                            for source, target, code in choices
                            if source or target
                        }
                    if not donors:
                        donors = {
                            (None, None, code)
                            for source, target, code in choices
                            if not source and not target
                        }
                    if len(donors) > 1 or (not donors and len({row[:2] for row in choices}) > 1):
                        ambiguous_count += 1
                        logging.warning(
                            "WAY4_CHANNEL_CONFLICT PAGE=%s DOC__SUMM__ID=%s RET_REF_NUMBER=%s "
                            "WAY4_VALUES=%s COMPATIBLE_VALUES=%s",
                            page_number, doc_id, target_ref, len(choices), len(donors),
                        )
                        continue
                    if not donors:
                        no_donor_count += 1
                        logging.warning(
                            "NO_COMPATIBLE_WAY4_DONOR PAGE=%s DOC__SUMM__ID=%s RET_REF_NUMBER=%s WAY4_VALUES=%s",
                            page_number, doc_id, target_ref, len(choices),
                        )
                        continue
                    updates.append((*next(iter(donors)), ref_number, doc_id))

                for offset in range(0, len(updates), batch_size):
                    batch = updates[offset:offset + batch_size]
                    updated_count += _update_staging_doc(batch)

                last_doc_id, last_amnd_date, last_ref_number = page[-1][:3]

            logging.info(
                "SYNC_FINISHED SUCCESS=%s FAILED=0 PAGES=%s SKIPPED_AMBIGUOUS=%s SKIPPED_MISSING_RRN=%s "
                "SKIPPED_NO_DONOR=%s",
                updated_count, page_number, ambiguous_count, missing_ref_count, no_donor_count,
            )
            if ambiguous_count or missing_ref_count or no_donor_count:
                logging.warning(
                    "CHECKPOINT_NOT_ADVANCED SKIPPED_AMBIGUOUS=%s SKIPPED_MISSING_RRN=%s SKIPPED_NO_DONOR=%s",
                    ambiguous_count, missing_ref_count, no_donor_count,
                )
                return None
            if not updated_count:
                return None
            return {"last_amnd_date": last_amnd_date.isoformat(), "count_data": updated_count}
        except Exception as exc:
            try:
                _save_error_log(f"PAGE={page_number} UPDATED={updated_count} ERROR={exc}")
            except Exception:
                logging.exception("FAILED_SAVE_ERROR_LOG")
            raise
        finally:
            if page_number:
                try:
                    _truncate_oracle_temp()
                except Exception:
                    logging.exception("FAILED_TRUNCATE_TMP_DOC_SYNC")

    @task
    @tracer.start_as_current_span(f"{dag_name}_task_show_result")
    def save_checkpoint(result):
        if not result:
            return
        if not result["last_amnd_date"]:
            return
        _save_last_amnd_date(datetime.fromisoformat(result["last_amnd_date"]), result["count_data"])

    candidate = get_candidate_doc()
    processed = sync_doc(candidate)
    save_checkpoint(processed)

dag_replication_settlement_doc()
