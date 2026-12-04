"""Write access to the test databases, used only by the mutation test (mutation.py).

Each writer is the matching reader with the read-only switch off plus `execute(sql)`, so the
connection setup stays in one place. Nothing here is used by the read-only checks.
"""

from .readers import (
    CubridReader,
    ExasolReader,
    H2Reader,
    IrisReader,
    MimerReader,
)


class _JdbcWrite:
    read_only = False

    def execute(self, sql: str) -> None:
        statement = self.conn.createStatement()
        try:
            statement.executeUpdate(sql)
        finally:
            statement.close()


class H2Writer(_JdbcWrite, H2Reader):
    pass


class CubridWriter(_JdbcWrite, CubridReader):
    pass


class ExasolWriter(ExasolReader):
    def execute(self, sql: str) -> None:
        self.conn.execute(sql)  # autocommit is on


class MimerWriter(MimerReader):
    read_only = False

    def execute(self, sql: str) -> None:
        cursor = self.conn.cursor()
        try:
            cursor.execute(sql)
        finally:
            cursor.close()
        self.conn.commit()


class IrisWriter(IrisReader):
    def execute(self, sql: str) -> None:
        from sqlalchemy import text

        self.conn.execute(text(sql))
        self.conn.commit()


WRITERS = {
    "h2": H2Writer,
    "cubrid": CubridWriter,
    "exasol": ExasolWriter,
    "mimer": MimerWriter,
    "iris": IrisWriter,
}
