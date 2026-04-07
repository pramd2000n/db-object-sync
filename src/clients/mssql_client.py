import pyodbc


def get_mssql_connection(config: dict):
    connection_string = (
        f"DRIVER={{{config['driver']}}};"
        f"SERVER={config['server']},{config['port']};"
        f"DATABASE={config['database']};"
        f"UID={config['user']};"
        f"PWD={config['password']};"
        "TrustServerCertificate=yes;"
    )

    connection = pyodbc.connect(connection_string)
    connection.autocommit = False
    return connection


def truncate_table(connection, table_name: str):
    with connection.cursor() as cursor:
        cursor.execute(f"TRUNCATE TABLE {table_name}")
    connection.commit()


def insert_rows(connection, table_name: str, target_columns: list, rows: list, batch_size: int = 5000):
    if not rows:
        return 0

    placeholders = ", ".join(["?"] * len(target_columns))
    column_list = ", ".join(target_columns)
    sql = f"INSERT INTO {table_name} ({column_list}) VALUES ({placeholders})"

    total_inserted = 0
    cursor = connection.cursor()
    cursor.fast_executemany = True

    for start in range(0, len(rows), batch_size):
        batch = rows[start:start + batch_size]
        values = [tuple(row[column] for column in target_columns) for row in batch]

        cursor.executemany(sql, values)
        connection.commit()

        total_inserted += len(values)
        print(f"Inserted batch: {total_inserted}/{len(rows)} rows into {table_name}")

    return total_inserted


def insert_sync_log(connection, table_name: str, start_time, end_time, rows_inserted: int, status: str, error_message: str = None):
    sql = """
        INSERT INTO dbo.sync_job_log
        (table_name, start_time, end_time, rows_inserted, status, error_message)
        VALUES (?, ?, ?, ?, ?, ?)
    """

    with connection.cursor() as cursor:
        cursor.execute(
            sql,
            table_name,
            start_time,
            end_time,
            rows_inserted,
            status,
            error_message
        )
    connection.commit()