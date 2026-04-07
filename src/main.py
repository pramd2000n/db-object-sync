from utils.config_loader import load_json_file
from clients.mysql_client import get_mysql_connection, set_mysql_database
from clients.mssql_client import get_mssql_connection
from core.sync_engine import run_sync
from config.db_config import mysql_config, mssql_config


def main():
    db_config = load_json_file("../config/db_config.json")
    table_configs = load_json_file("../config/tables.json")

    mysql_conn = None
    mssql_conn = None

    try:
        mysql_conn = get_mysql_connection(db_config["mysql"])
        print("MySQL connection successful")

        mssql_conn = get_mssql_connection(db_config["mssql"])
        print("MSSQL connection successful")

        run_sync(
            mysql_conn=mysql_conn,
            mssql_conn=mssql_conn,
            table_configs=table_configs,
            chunk_size=5000,
            retry_count=2,
            retry_delay=5,
            resume=True
        )

        print("Sync finished successfully")

    except KeyboardInterrupt:
        print("\nSync stopped by user")

    except Exception as ex:
        print("Sync failed:", ex)
        raise

    finally:
        if mysql_conn:
            try:
                mysql_conn.close()
                print("MySQL connection closed")
            except Exception:
                pass

        if mssql_conn:
            try:
                mssql_conn.close()
                print("MSSQL connection closed")
            except Exception:
                pass


if __name__ == "__main__":
    main()