from dotenv import load_dotenv
import os

load_dotenv()

mysql_config = {
    "host": os.getenv("MYSQL_HOST"),
    "port": os.getenv("MYSQL_PORT"),
    "user": os.getenv("MYSQL_USER"),
    "password": os.getenv("MYSQL_PASSWORD")
}

mssql_config = {
    "driver": os.getenv("MSSQL_DRIVER"),
    "server": os.getenv("MSSQL_SERVER"),
    "port": os.getenv("MSSQL_PORT"),
    "database": os.getenv("MSSQL_DATABASE"),
    "user": os.getenv("MSSQL_USER"),
    "password": os.getenv("MSSQL_PASSWORD")
}