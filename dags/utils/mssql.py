import json

from airflow.sdk import BaseHook

from dags.utils.base_sql import BaseSQL
from dags.utils.models.connection_model import ConnectionModel
import polars as pl
from sqlalchemy import Connection, PoolProxiedConnection, create_engine

class MSSQLHook(BaseSQL):
    def __init__(self, **kwargs) -> None:
        super().__init__()
        self.logger.info("CONNECT TO MSSQL")

    def __setconnection__(self, connection_id:str=None) -> Connection:
        try:
            conn = BaseHook.get_connection(connection_id)
            extra_json = json.loads(conn.extra)
            connection_obj = ConnectionModel(
                username_dap=extra_json.get("username_dap", ""),
                password_dap=extra_json.get("password_dap", ""),
                host=conn.host,
                port=str(conn.port),
                schema=conn.schema
            )

            username = self.conjur_manager.get_conjur_value(connection_obj.username_dap) if extra_json.get("username_dap") else conn.login
            password = self.conjur_manager.get_conjur_value(connection_obj.password_dap) if extra_json.get("password_dap") else conn.password
            driver = "ODBC Driver 17 for SQL Server"

            connection = f"mssql+pyodbc://{username}:{password}@{connection_obj.host}/{connection_obj.schema}?driver={driver}&MultiSubnetFailover=yes"
            engine = create_engine(connection, pool_size=1, max_overflow=0, pool_timeout=30, pool_pre_ping=True)
            conn_stream = engine.connect()

            return conn_stream

        except Exception as e:
            error_message = str(e)
            print(f"An error occurred: {error_message}")
            print(f"Exception Type: {type(e).__name__}")
            raise RuntimeError(f"FAILED {e}")

    def __setconnection_cursor__(self, connection_id:str=None) -> PoolProxiedConnection:
        try:
            conn = BaseHook.get_connection(connection_id)
            extra_json = json.loads(conn.extra)
            connection_obj = ConnectionModel(
                username_dap=extra_json.get("username_dap", ""),
                password_dap=extra_json.get("password_dap", ""),
                host=conn.host,
                port=str(conn.port),
                schema=conn.schema
            )

            username = self.conjur_manager.get_conjur_value(connection_obj.username_dap) if extra_json.get("username_dap") else conn.login
            password = self.conjur_manager.get_conjur_value(connection_obj.password_dap) if extra_json.get("password_dap") else conn.password
            driver = "ODBC Driver 17 for SQL Server"

            connection = f"mssql+pyodbc://{username}:{password}@{connection_obj.host}/{connection_obj.schema}?driver={driver}&MultiSubnetFailover=yes"
            engine = create_engine(connection, pool_size=1, max_overflow=0, pool_timeout=30, pool_pre_ping=True)
            conn_stream = engine.raw_connection()

            return conn_stream

        except Exception as e:
            error_message = str(e)
            print(f"An error occurred: {error_message}")
            print(f"Exception Type: {type(e).__name__}")
            raise RuntimeError(f"FAILED {e}")

    def read_polars(self, sql=None, connection_id=None):
        if not sql:
            raise ValueError("sql must be provided")

        try:
            conn_stream = self.__setconnection__(connection_id=connection_id)

            print("Berhasil setconnection")

            df = pl.read_database(query=sql, connection=conn_stream)
            conn_stream.close()

            return df
        except Exception as e:
            raise RuntimeError(str(e))
