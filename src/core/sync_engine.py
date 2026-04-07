from datetime import datetime
import time

from clients.mysql_client import stream_rows, set_mysql_database
from clients.mssql_client import truncate_table, insert_rows, insert_sync_log
from core.transformer import transform_value
from utils.logger import get_logger


logger = get_logger()


def get_successfully_completed_tables(mssql_conn):
    completed = set()
    cursor = mssql_conn.cursor()

    try:
        cursor.execute("""
            SELECT table_name
            FROM sync_job_log
            WHERE status = 'SUCCESS'
            AND CAST(start_time AS DATE) = CAST(GETDATE() AS DATE)
        """)
        rows = cursor.fetchall()

        for row in rows:
            table_name = row[0] if not isinstance(row, dict) else row["table_name"]
            completed.add(table_name)

    finally:
        cursor.close()

    return completed


def _safe_mysql_ping(mysql_conn):
    try:
        if hasattr(mysql_conn, "ping"):
            try:
                mysql_conn.ping(reconnect=True)
            except TypeError:
                mysql_conn.ping()
    except Exception as ex:
        logger.warning(f"MySQL ping failed: {ex}")


def _safe_mssql_ping(mssql_conn):
    try:
        cursor = mssql_conn.cursor()
        cursor.execute("SELECT 1")
        cursor.fetchone()
        cursor.close()
    except Exception as ex:
        logger.warning(f"MSSQL ping failed: {ex}")


def _safe_rollback(mssql_conn):
    try:
        mssql_conn.rollback()
    except Exception:
        pass


def _safe_insert_sync_log(
    mssql_conn,
    table_name,
    start_time,
    end_time,
    rows_inserted,
    status,
    error_message
):
    try:
        insert_sync_log(
            mssql_conn,
            table_name=table_name,
            start_time=start_time,
            end_time=end_time,
            rows_inserted=rows_inserted,
            status=status,
            error_message=error_message
        )
    except Exception as log_ex:
        logger.error(f"Failed to write sync log for {table_name}: {log_ex}")
        print(f"Failed to write sync log for {table_name}: {log_ex}")


def _get_table_runtime_settings(source_db, source_table, default_chunk_size, default_retry_count, default_retry_delay):
    table_key = f"{source_db}.{source_table}"

    # Special handling for large/problematic table
    if table_key == "bnpl_payment_db.order_transaction":
        return 10000, 3, 10

    return default_chunk_size, default_retry_count, default_retry_delay


def _quote_mysql_identifier(name: str) -> str:
    return f"`{str(name).replace('`', '``')}`"


def _get_unique_source_columns(column_mappings):
    seen = set()
    cols = []

    for mapping in column_mappings:
        source_col = mapping["source"]
        if source_col not in seen:
            seen.add(source_col)
            cols.append(source_col)

    return cols


def _fetch_rows_by_id(mysql_conn, source_db, source_table, source_columns, last_id, limit):
    set_mysql_database(mysql_conn, source_db)

    quoted_columns = ", ".join(_quote_mysql_identifier(col) for col in source_columns)
    quoted_table = _quote_mysql_identifier(source_table)

    query = f"""
        SELECT {quoted_columns}
        FROM {quoted_table}
        WHERE `id` > %s
        ORDER BY `id`
        LIMIT %s
    """

    cursor = mysql_conn.cursor()
    try:
        cursor.execute(query, (last_id, limit))
        rows = cursor.fetchall()
        return rows
    finally:
        cursor.close()


def _transform_chunk(source_chunk, column_mappings):
    transformed_rows = []

    for src_row in source_chunk:
        target_row = {}

        for mapping in column_mappings:
            source_col = mapping["source"]
            target_col = mapping["target"]
            target_type = mapping["target_type"]

            source_value = src_row.get(source_col)
            target_value = transform_value(source_value, target_type)

            target_row[target_col] = target_value

        transformed_rows.append(target_row)

    return transformed_rows


def _sync_regular_table(
    mysql_conn,
    mssql_conn,
    source_query,
    target_table,
    column_mappings,
    table_chunk_size
):
    total_inserted = 0
    target_columns = [col["target"] for col in column_mappings]

    for source_chunk in stream_rows(
        mysql_conn,
        source_query,
        chunk_size=table_chunk_size
    ):
        transformed_rows = _transform_chunk(source_chunk, column_mappings)

        inserted_count = insert_rows(
            mssql_conn,
            target_table,
            target_columns,
            transformed_rows,
            batch_size=table_chunk_size
        )

        total_inserted += inserted_count
        logger.info(f"{target_table}: inserted {total_inserted} rows so far")
        print(f"Inserted total so far: {total_inserted} rows into {target_table}")

    return total_inserted


def _sync_order_transaction_by_id(
    mysql_conn,
    mssql_conn,
    source_db,
    source_table,
    target_table,
    column_mappings,
    table_chunk_size
):
    total_inserted = 0
    last_id = 0
    target_columns = [col["target"] for col in column_mappings]
    source_columns = _get_unique_source_columns(column_mappings)

    if "id" not in source_columns:
        source_columns.insert(0, "id")

    while True:
        _safe_mysql_ping(mysql_conn)
        _safe_mssql_ping(mssql_conn)

        source_chunk = _fetch_rows_by_id(
            mysql_conn=mysql_conn,
            source_db=source_db,
            source_table=source_table,
            source_columns=source_columns,
            last_id=last_id,
            limit=table_chunk_size
        )

        if not source_chunk:
            break

        transformed_rows = _transform_chunk(source_chunk, column_mappings)

        inserted_count = insert_rows(
            mssql_conn,
            target_table,
            target_columns,
            transformed_rows,
            batch_size=table_chunk_size
        )

        total_inserted += inserted_count
        last_id = source_chunk[-1]["id"]

        logger.info(
            f"{target_table}: inserted {total_inserted} rows so far "
            f"(last_id={last_id})"
        )
        print(
            f"Inserted total so far: {total_inserted} rows into {target_table} "
            f"(last_id={last_id})"
        )

    return total_inserted


def run_sync(
    mysql_conn,
    mssql_conn,
    table_configs: list,
    chunk_size: int = 5000,
    retry_count: int = 2,
    retry_delay: int = 5,
    resume: bool = True
):
    completed_tables = set()
    failed_tables = []

    if resume:
        try:
            completed_tables = get_successfully_completed_tables(mssql_conn)
            logger.info(f"Loaded {len(completed_tables)} completed tables from sync_job_log")
            print(f"Loaded {len(completed_tables)} completed tables from sync_job_log")
        except Exception as ex:
            logger.warning(f"Could not load completed tables from sync_job_log: {ex}")
            print(f"Could not load completed tables from sync_job_log: {ex}")

    for table_cfg in table_configs:
        if not table_cfg.get("enabled", False):
            continue

        source_db = table_cfg["source_db"]
        source_table = table_cfg["source_table"]
        target_table = table_cfg["target_table"]
        source_query = table_cfg["source_query"]
        column_mappings = table_cfg["column_mappings"]
        mode = table_cfg["mode"]

        table_key = f"{source_db}.{source_table}"

        table_chunk_size, table_retry_count, table_retry_delay = _get_table_runtime_settings(
            source_db=source_db,
            source_table=source_table,
            default_chunk_size=chunk_size,
            default_retry_count=retry_count,
            default_retry_delay=retry_delay
        )

        if resume and table_key in completed_tables:
            logger.info(f"Skipping already completed table: {table_key}")
            print(f"Skipping already completed table: {table_key}")
            continue

        attempt = 0
        success = False

        while attempt <= table_retry_count and not success:
            start_time = datetime.now()
            total_inserted = 0

            try:
                attempt += 1

                _safe_mysql_ping(mysql_conn)
                _safe_mssql_ping(mssql_conn)
                set_mysql_database(mysql_conn, source_db)

                logger.info(
                    f"Starting sync attempt {attempt}: {table_key} -> {target_table} "
                    f"(chunk_size={table_chunk_size})"
                )
                print(
                    f"Starting sync attempt {attempt}: {table_key} -> {target_table} "
                    f"(chunk_size={table_chunk_size})"
                )

                if mode == "truncate_load":
                    truncate_table(mssql_conn, target_table)
                    logger.info(f"Truncated target table {target_table}")
                    print(f"Truncated target table {target_table}")

                if table_key == "bnpl_payment_db.order_transaction":
                    total_inserted = _sync_order_transaction_by_id(
                        mysql_conn=mysql_conn,
                        mssql_conn=mssql_conn,
                        source_db=source_db,
                        source_table=source_table,
                        target_table=target_table,
                        column_mappings=column_mappings,
                        table_chunk_size=table_chunk_size
                    )
                else:
                    total_inserted = _sync_regular_table(
                        mysql_conn=mysql_conn,
                        mssql_conn=mssql_conn,
                        source_query=source_query,
                        target_table=target_table,
                        column_mappings=column_mappings,
                        table_chunk_size=table_chunk_size
                    )

                end_time = datetime.now()

                _safe_insert_sync_log(
                    mssql_conn=mssql_conn,
                    table_name=table_key,
                    start_time=start_time,
                    end_time=end_time,
                    rows_inserted=total_inserted,
                    status="SUCCESS",
                    error_message=None
                )

                logger.info(f"Completed sync: {table_key} -> {target_table}, total rows: {total_inserted}")
                print(f"Completed sync: {table_key} -> {target_table}")
                print(f"Total inserted into {target_table}: {total_inserted}")

                success = True

            except KeyboardInterrupt:
                end_time = datetime.now()
                error_message = "Stopped by user"

                logger.warning(f"Sync stopped by user for {table_key}")
                print(f"\nStopping sync safely for {table_key}...")

                _safe_rollback(mssql_conn)

                _safe_insert_sync_log(
                    mssql_conn=mssql_conn,
                    table_name=table_key,
                    start_time=start_time,
                    end_time=end_time,
                    rows_inserted=total_inserted,
                    status="STOPPED",
                    error_message=error_message
                )

                print("Sync stopped by user.")
                raise

            except Exception as ex:
                end_time = datetime.now()
                error_message = str(ex)

                logger.exception(f"Sync failed for {table_key} on attempt {attempt}")
                print(f"Sync failed for {table_key} on attempt {attempt}: {error_message}")

                _safe_rollback(mssql_conn)

                _safe_insert_sync_log(
                    mssql_conn=mssql_conn,
                    table_name=table_key,
                    start_time=start_time,
                    end_time=end_time,
                    rows_inserted=total_inserted,
                    status="FAILED",
                    error_message=error_message
                )

                if attempt <= table_retry_count:
                    logger.info(f"Retrying {source_table} after {table_retry_delay} seconds...")
                    print(f"Retrying {source_table} after {table_retry_delay} seconds...")

                    # best effort health check before retry
                    _safe_mysql_ping(mysql_conn)
                    _safe_mssql_ping(mssql_conn)

                    time.sleep(table_retry_delay)
                else:
                    logger.error(f"Giving up on {source_table} after {attempt} attempts")
                    print(f"Giving up on {source_table} after {attempt} attempts")
                    failed_tables.append(table_key)

    if failed_tables:
        failed_list = ", ".join(failed_tables)
        raise Exception(f"Sync completed with failures. Failed tables: {failed_list}")

    logger.info("All enabled tables synced successfully")
    print("All enabled tables synced successfully")