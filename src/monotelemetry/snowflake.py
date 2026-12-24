from snowflake.connector import SnowflakeConnection

from ._database import BatchSink, json_array, validate_table

_INSERT = """
    INSERT INTO IDENTIFIER(?) (time, name, source, context, body)
    SELECT TO_TIMESTAMP_NTZ(value:time::STRING, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'),
           value:name::STRING, value:source, value:context, value:body
    FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))
"""


class SnowflakeSink(BatchSink):
    def __init__(self, connection: SnowflakeConnection, table: str = "events"):
        self._connection = connection
        self._table = validate_table(table)
        super().__init__()

    def _write(self, rows: list[str]) -> None:
        with self._connection.cursor() as cursor:
            cursor.execute(_INSERT, (self._table, json_array(rows)), _force_qmark_paramstyle=True)
            if cursor.rowcount not in (None, -1, len(rows)):
                raise RuntimeError("Unexpected Snowflake insert count")
