import pymysql
from pymysql.cursors import DictCursor, SSDictCursor


def get_mysql_connection(config: dict):
    return pymysql.connect(
        host=config["host"],
        port=config["port"],
        user=config["user"],
        password=config["password"],
        cursorclass=DictCursor,
        autocommit=False
    )

def get_mysql_connection(config: dict):
    return pymysql.connect(
        host=config["host"],
        port=config["port"],
        user=config["user"],
        password=config["password"],
        cursorclass=SSDictCursor,   
        autocommit=False,
        charset="utf8mb4",
        connect_timeout=30,
        read_timeout=600,
        write_timeout=600
    )

def fetch_chunk_by_id(connection, database_name: str, table_name: str, last_id: int, limit: int, columns_sql: str = "*"):
    connection.select_db(database_name)
    query = f"""
        SELECT {columns_sql}
        FROM {table_name}
        WHERE id > %s
        ORDER BY id
        LIMIT %s
    """
    with connection.cursor() as cursor:
        cursor.execute(query, (last_id, limit))
        return cursor.fetchall()


def set_mysql_database(connection, database_name: str):
    connection.select_db(database_name)


def fetch_rows(connection, query: str):
    with connection.cursor() as cursor:
        cursor.execute(query)
        return cursor.fetchall()


def stream_rows(connection, query: str, chunk_size: int = 5000):
    cursor = connection.cursor()
    cursor.execute(query)



    try:
        while True:
            rows = cursor.fetchmany(chunk_size)
            if not rows:
                break
            yield rows
    finally:
        cursor.close()