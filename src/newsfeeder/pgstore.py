"""News store on PostgreSQL (optional backend; plain PostgreSQL, no extension needed).

Same public methods and semantics as `store.NewsStore` (SQLite): the shared SQL lives there, this class only swaps what
differs (connection, insert returning the id, NULL-safe equality, the search layer). Readers use the connection pool and a
transaction per call; the single crawler is guarded by an advisory lock (`acquire_writer_lock`). Needs the `postgres` extra.
"""
from contextlib import nullcontext

from newsfeeder.clock import Clock, SystemClock
from newsfeeder.errors import ConfigError
from newsfeeder.pgdb import IDENTITY_TABLES, PgDb
from newsfeeder.store import NewsStore, _table


class PostgresNewsStore(NewsStore):
    kind = "postgres"
    _IS = "IS NOT DISTINCT FROM"

    def __init__(self, dsn: str, schema: str, clock: Clock | None = None, *, readonly: bool = False):
        self.clock = clock or SystemClock()
        self._lock = nullcontext()             # the database serialises writers; readers run on pooled connections
        self.schema = schema
        self.db = PgDb(dsn, schema, readonly=readonly)
        if not readonly:
            try:
                self.db.ensure_schema()
            except BaseException:
                self.db.close()
                raise

    def close(self) -> None:
        self.db.close()

    def acquire_writer_lock(self) -> None:
        if not self.db.acquire_writer_lock():
            raise ConfigError(f"another crawler or daemon already writes to this PostgreSQL database (schema {self.schema}); "
                              "stop it first (only one writer per database)")

    def check_writer_lock(self) -> None:
        if not self.db.writer_lock_alive():
            raise ConfigError(f"lost the writer lock on PostgreSQL schema {self.schema} (the connection that held it ended); "
                              "another process may now write: stop and restart newsfeeder")

    def _insert_item(self, values) -> int:
        row = self.db.execute(
            "INSERT INTO items (source, url, title, body, published_at, published_tz, fetched_at, sort_at, raw_hash, lang)"
            " VALUES (?,?,?,?,?,?,?,?,?,?) RETURNING id", values).fetchone()
        return row[0]

    def _search_rows(self, words, limit):
        """The search layer of this backend: the generated tsvector `items.fts` (GIN index). Every word is a phrase query
        ('simple' configuration, so `foo_bar` means foo followed by bar, as in FTS5) and all words must match."""
        query = " && ".join("phraseto_tsquery('simple', nf_norm(?))" for _ in words)
        return self.db.execute(
            f"SELECT i.* FROM items i WHERE i.fts @@ ({query}) ORDER BY i.sort_at DESC, i.id DESC LIMIT ?",
            [*words, limit]).fetchall()

    # migration hooks ------------------------------------------------------------------------------------------
    def stream_rows(self, table, columns, order, size=5000):
        for batch in self.db.stream(f"SELECT {', '.join(columns)} FROM {_table(table)} ORDER BY {order}", size):
            yield [tuple(r) for r in batch]

    def clear_table(self, table: str) -> None:
        self.db.execute(f"DELETE FROM {_table(table)}")

    def finish_import(self, tables) -> None:
        self.db.fix_sequences([t for t in tables if t in IDENTITY_TABLES])
