"""Alembic migrations on NusaDB. Skipped when Alembic is not installed."""

from __future__ import annotations

import io
import sys
import unittest
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_driver import _Server  # noqa: E402

try:
    import sqlalchemy as sa
    from alembic.autogenerate import compare_metadata, produce_migrations
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext
    from sqlalchemy.dialects import registry

    from nusadb.sqlalchemy import ARRAY, INTERVAL

    HAVE_ALEMBIC = True
except ImportError:  # pragma: no cover - environment without Alembic
    HAVE_ALEMBIC = False


def _metadata() -> Any:
    meta = sa.MetaData()
    sa.Table(
        "al_owner",
        meta,
        sa.Column("id", sa.Integer, sa.Identity(start=10), primary_key=True),
        sa.Column("name", sa.String(40), nullable=False, unique=True),
    )
    sa.Table(
        "al_item",
        meta,
        sa.Column("id", sa.BigInteger, primary_key=True),
        sa.Column("owner_id", sa.ForeignKey("al_owner.id", ondelete="CASCADE"), nullable=False),
        sa.Column("title", sa.Text, server_default="x"),
        sa.Column("pages", sa.Integer, server_default="7", index=True),
        sa.Column("ok", sa.Boolean, server_default=sa.true()),
        sa.Column("price", sa.Numeric(10, 2), server_default=sa.text("1.5")),
        sa.Column("made", sa.DateTime(timezone=True), server_default=sa.func.now()),
        sa.Column("twice", sa.Integer, sa.Computed("pages * 2")),
        sa.Column("length", sa.Interval),
        sa.Column("span", INTERVAL),
        sa.Column("tags", ARRAY(sa.Text)),
        sa.Column("counts", ARRAY(sa.BigInteger)),
        sa.Column("ref", sa.Uuid),
        sa.Column("meta", sa.JSON),
        sa.CheckConstraint("pages > 0", name="al_item_pages"),
        sa.UniqueConstraint("owner_id", "title", name="al_item_title"),
    )
    return meta


@unittest.skipUnless(HAVE_ALEMBIC, "Alembic not installed")
class AlembicTests(unittest.TestCase):
    server: _Server

    @classmethod
    def setUpClass(cls) -> None:
        registry.register("nusadb", "nusadb.sqlalchemy", "NusaDialect")
        cls.server = _Server()
        cls.engine = sa.create_engine(f"nusadb://u@127.0.0.1:{cls.server.port}/nusadb")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.engine.dispose()
        cls.server.stop()

    def tearDown(self) -> None:
        meta = sa.MetaData()
        meta.reflect(self.engine)
        meta.drop_all(self.engine)

    def context(self, conn: Any, **opts: Any) -> Any:
        opts = {"compare_type": True, "compare_server_default": True, **opts}
        return MigrationContext.configure(conn, opts=opts)

    def test_autogenerate_builds_the_tables_and_then_finds_nothing_to_do(self) -> None:
        meta = _metadata()
        with self.engine.begin() as conn:
            context = self.context(conn)
            script = produce_migrations(context, meta)
            operations = Operations(context)
            for op in script.upgrade_ops.ops:
                for one in getattr(op, "ops", [op]):
                    operations.invoke(one)
            self.assertEqual(compare_metadata(self.context(conn), meta), [])
            owner = meta.tables["al_owner"]
            self.assertEqual(conn.scalar(owner.insert().returning(owner.c.id), {"name": "a"}), 10)

    def test_autogenerate_sees_what_changed(self) -> None:
        meta = _metadata()
        meta.create_all(self.engine)
        item = meta.tables["al_item"]
        item.c.title.server_default = sa.DefaultClause("y")
        item.c.price.type = sa.Text()
        item.c.ok.nullable = False
        item.append_column(sa.Column("extra", sa.Integer))
        with self.engine.begin() as conn:
            found = compare_metadata(self.context(conn), meta)
        kinds = {(d[0][0] if isinstance(d, list) else d[0]) for d in found}
        self.assertEqual(kinds, {"add_column", "modify_default", "modify_type", "modify_nullable"})

    def test_operations(self) -> None:
        with self.engine.begin() as conn:
            op = Operations(self.context(conn))
            op.create_table(
                "al_ops", sa.Column("id", sa.Integer, primary_key=True), sa.Column("a", sa.Integer)
            )
            op.add_column(
                "al_ops", sa.Column("b", sa.String(10), nullable=False, server_default="q")
            )
            op.alter_column(
                "al_ops",
                "a",
                new_column_name="c",
                type_=sa.BigInteger(),
                nullable=False,
                server_default="3",
            )
            op.create_index("al_ops_c", "al_ops", ["c"])
            op.create_unique_constraint("al_ops_b", "al_ops", ["b"])
            op.create_check_constraint("al_ops_pos", "al_ops", "c > 0")
            op.bulk_insert(sa.table("al_ops", sa.column("b", sa.String)), [{"b": "z"}])
            self.assertEqual(
                tuple(conn.execute(sa.text("SELECT id, c, b FROM al_ops")).one()), (1, 3, "z")
            )
            columns = {c["name"]: c for c in sa.inspect(conn).get_columns("al_ops")}
            self.assertIsInstance(columns["c"]["type"], sa.BigInteger)
            self.assertFalse(columns["c"]["nullable"])
            op.drop_index("al_ops_c", "al_ops")
            op.drop_constraint("al_ops_b", "al_ops", type_="unique")
            op.drop_constraint("al_ops_pos", "al_ops", type_="check")
            op.drop_column("al_ops", "b")
            op.rename_table("al_ops", "al_renamed")
            self.assertEqual(
                [c["name"] for c in sa.inspect(conn).get_columns("al_renamed")], ["id", "c"]
            )

    def test_a_failed_migration_leaves_nothing(self) -> None:
        with self.assertRaises(sa.exc.DBAPIError), self.engine.begin() as conn:
            op = Operations(self.context(conn))
            op.create_table("al_half", sa.Column("id", sa.Integer, primary_key=True))
            op.execute("SELECT * FROM al_no_such_table")
        self.assertNotIn("al_half", sa.inspect(self.engine).get_table_names())

    def test_offline_script(self) -> None:
        out = io.StringIO()
        context = MigrationContext.configure(
            dialect_name="nusadb", opts={"as_sql": True, "output_buffer": out}
        )
        Operations(context).create_table(
            "al_script", sa.Column("id", sa.Integer, sa.Identity(start=5), primary_key=True)
        )
        self.assertIn(
            "ALTER SEQUENCE al_script_id_seq START WITH 5 RESTART WITH 5;", out.getvalue()
        )


if __name__ == "__main__":
    unittest.main()
