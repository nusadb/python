"""The SQLAlchemy dialects (``nusadb://`` and ``nusadb+asyncio://``) against a real server.

Run: ``python -m unittest discover -s tests``. Skipped when SQLAlchemy (or, for the asyncio
dialect, greenlet) is not installed.
"""

from __future__ import annotations

import datetime as dt
import enum
import sys
import unittest
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import nusadb  # noqa: E402
from test_driver import _Server  # noqa: E402

try:
    import sqlalchemy as sa
    from sqlalchemy import (
        JSON,
        BigInteger,
        Boolean,
        CheckConstraint,
        Column,
        Date,
        DateTime,
        Enum,
        ForeignKey,
        Index,
        Integer,
        Interval,
        LargeBinary,
        Numeric,
        String,
        Text,
        Time,
        UniqueConstraint,
        Uuid,
        create_engine,
        func,
        inspect,
        select,
    )
    from sqlalchemy.dialects import registry
    from sqlalchemy.orm import DeclarativeBase, Session, relationship

    HAVE_SQLALCHEMY = True
except ImportError:  # pragma: no cover - environment without SQLAlchemy
    HAVE_SQLALCHEMY = False

try:
    import greenlet  # noqa: F401

    HAVE_GREENLET = True
except ImportError:  # pragma: no cover
    HAVE_GREENLET = False

if HAVE_SQLALCHEMY:
    registry.register("nusadb", "nusadb.sqlalchemy", "NusaDialect")
    registry.register("nusadb.asyncio", "nusadb.sqlalchemy", "NusaDialect_asyncio")

    class Mood(enum.Enum):
        happy = "happy"
        sad = "sad"

    class Base(DeclarativeBase):
        pass

    class Author(Base):
        __tablename__ = "sa_authors"
        id = Column(Integer, primary_key=True)
        name = Column(String(40), nullable=False, unique=True)
        books = relationship("Book", back_populates="author", cascade="all, delete-orphan")

    class Book(Base):
        __tablename__ = "sa_books"
        __table_args__ = (
            Index("sa_books_title", "title"),
            CheckConstraint("pages > 0", name="sa_books_pages_positive"),
        )
        id = Column(BigInteger, primary_key=True)
        author_id = Column(Integer, ForeignKey("sa_authors.id", ondelete="CASCADE"), nullable=False)
        title = Column(Text, nullable=False)
        pages = Column(Integer, nullable=False)
        price = Column(Numeric(10, 2))
        published = Column(Date)
        added = Column(DateTime(timezone=True))
        read_time = Column(Interval)
        cover = Column(LargeBinary)
        ref = Column(Uuid)
        meta = Column(JSON)
        mood = Column(Enum(Mood))
        in_print = Column(Boolean, default=True)
        author = relationship("Author", back_populates="books")

    class Plain(Base):
        __tablename__ = "sa_plain"
        id = Column(Integer, primary_key=True, autoincrement=False)
        name = Column(String)


def _server_url(server: _Server, driver: str = "nusadb") -> str:
    return f"{driver}://u@127.0.0.1:{server.port}/nusadb"


@unittest.skipUnless(HAVE_SQLALCHEMY, "SQLAlchemy not installed")
class SqlAlchemyTests(unittest.TestCase):
    server: _Server

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = _Server()
        cls.engine = create_engine(_server_url(cls.server), pool_pre_ping=True)
        Base.metadata.create_all(cls.engine)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.engine.dispose()
        cls.server.stop()

    def setUp(self) -> None:
        with Session(self.engine) as session:
            session.query(Book).delete()
            session.query(Author).delete()
            session.query(Plain).delete()
            session.commit()

    def test_identity_ids_come_back_through_returning(self) -> None:
        with Session(self.engine) as session:
            ann = Author(name="ann", books=[Book(title="a", pages=10), Book(title="b", pages=20)])
            bob = Author(name="bob")
            session.add_all([ann, bob])
            session.commit()
            self.assertIsNotNone(ann.id)
            self.assertNotEqual(ann.id, bob.id)
            self.assertEqual(sorted(b.id is not None for b in ann.books), [True, True])
            self.assertEqual(
                session.scalars(
                    select(Book.title).where(Book.author_id == ann.id).order_by(Book.title)
                ).all(),
                ["a", "b"],
            )

    def test_bulk_insert_returns_every_id_in_order(self) -> None:
        with Session(self.engine) as session:
            author = Author(name="bulk")
            session.add(author)
            session.flush()
            rows = session.scalars(
                sa.insert(Book).returning(Book.id, sort_by_parameter_order=True),
                [{"author_id": author.id, "title": f"t{i}", "pages": i + 1} for i in range(50)],
            ).all()
            self.assertEqual(len(rows), 50)
            self.assertEqual(rows, sorted(rows))
            session.commit()
            self.assertEqual(session.scalar(select(func.count()).select_from(Book)), 50)

    def test_types_round_trip(self) -> None:
        added = dt.datetime(2026, 10, 9, 8, 30, 15, 250000, tzinfo=dt.timezone.utc)
        ref = uuid.uuid4()
        with Session(self.engine) as session:
            book = Book(
                author=Author(name="types"),
                title="t",
                pages=3,
                price=Decimal("12.50"),
                published=dt.date(2026, 1, 2),
                added=added,
                read_time=dt.timedelta(hours=5, minutes=3),
                cover=b"\x00\xffbin",
                ref=ref,
                meta={"tags": ["x", "y"], "n": 1},
                mood=Mood.sad,
            )
            session.add(book)
            session.commit()
            book_id = book.id
        with Session(self.engine) as session:
            got = session.get(Book, book_id)
            self.assertEqual(got.price, Decimal("12.50"))
            self.assertEqual(got.published, dt.date(2026, 1, 2))
            self.assertEqual(got.added, added)
            self.assertEqual(got.read_time, dt.timedelta(hours=5, minutes=3))
            self.assertEqual(got.cover, b"\x00\xffbin")
            self.assertEqual(got.ref, ref)
            self.assertEqual(got.meta, {"tags": ["x", "y"], "n": 1})
            self.assertIs(got.mood, Mood.sad)
            self.assertIs(got.in_print, True)

    def test_json_elements_scalars_and_text_columns(self) -> None:
        with Session(self.engine) as session:
            author = Author(name="json")
            session.add(author)
            session.flush()
            docs = [{"n": 1, "tags": ["x", "y"]}, {"n": 2, "tags": ["z"]}, "hello", [1, 2], None]
            for i, doc in enumerate(docs):
                session.add(Book(author_id=author.id, title=f"j{i}", pages=1, meta=doc))
            session.commit()
            by_title = dict(session.execute(select(Book.title, Book.meta)).all())
            self.assertEqual([by_title[f"j{i}"] for i in range(5)], docs)
            self.assertEqual(
                session.scalars(select(Book.title).where(Book.meta["n"].as_integer() == 2)).all(),
                ["j1"],
            )
            self.assertEqual(
                session.scalar(
                    select(Book.meta[("tags", 1)].as_string()).where(Book.title == "j0")
                ),
                "y",
            )
            self.assertEqual(
                session.scalar(select(Book.meta["tags"]).where(Book.title == "j0")), ["x", "y"]
            )
            # A JSON value bound into an expression is JSON to the server, not text.
            bound = sa.bindparam("doc", {"a": {"b": 5}}, type_=JSON)
            self.assertEqual(session.scalar(select(bound[("a", "b")].as_integer())), 5)
        with self.engine.begin() as conn:
            conn.exec_driver_sql("CREATE TABLE IF NOT EXISTS sa_raw (id INT PRIMARY KEY, doc TEXT)")
            conn.exec_driver_sql("DELETE FROM sa_raw")
            conn.exec_driver_sql("""INSERT INTO sa_raw VALUES (1, '{"k": [1, 2]}')""")
        raw = sa.Table("sa_raw", sa.MetaData(), Column("id", Integer), Column("doc", JSON))
        with self.engine.connect() as conn:
            self.assertEqual(conn.scalar(select(raw.c.doc)), {"k": [1, 2]})

    def test_update_delete_and_cascade(self) -> None:
        with Session(self.engine) as session:
            author = Author(name="c", books=[Book(title="x", pages=1)])
            session.add(author)
            session.commit()
            author.name = "c2"
            session.commit()
            self.assertEqual(
                session.scalar(select(Author.name).where(Author.id == author.id)), "c2"
            )
            session.execute(sa.delete(Author).where(Author.id == author.id))
            session.commit()
            # The foreign key cascades on the server.
            self.assertEqual(session.scalar(select(func.count()).select_from(Book)), 0)

    def test_limit_offset_and_rollback(self) -> None:
        with Session(self.engine) as session:
            session.add_all([Plain(id=i, name=f"n{i}") for i in range(10)])
            session.commit()
            names = session.scalars(select(Plain.name).order_by(Plain.id).limit(3).offset(2)).all()
            self.assertEqual(names, ["n2", "n3", "n4"])
            session.add(Plain(id=100, name="gone"))
            session.flush()
            session.rollback()
            self.assertIsNone(session.get(Plain, 100))

    def test_reflection(self) -> None:
        insp = inspect(self.engine)
        self.assertIn("sa_books", insp.get_table_names())
        self.assertTrue(insp.has_table("sa_books"))
        self.assertFalse(insp.has_table("sa_nothing"))
        columns = {c["name"]: c for c in insp.get_columns("sa_books")}
        self.assertIsInstance(columns["id"]["type"], sa.BIGINT)
        self.assertTrue(columns["id"]["autoincrement"])
        self.assertFalse(columns["title"]["nullable"])
        self.assertIsInstance(columns["price"]["type"], sa.NUMERIC)
        self.assertEqual(
            (columns["price"]["type"].precision, columns["price"]["type"].scale), (10, 2)
        )
        self.assertTrue(columns["added"]["type"].timezone)
        self.assertEqual(insp.get_pk_constraint("sa_books")["constrained_columns"], ["id"])
        fks = insp.get_foreign_keys("sa_books")
        self.assertEqual(len(fks), 1)
        self.assertEqual(fks[0]["referred_table"], "sa_authors")
        self.assertEqual(fks[0]["referred_columns"], ["id"])
        self.assertEqual(fks[0]["constrained_columns"], ["author_id"])
        self.assertEqual(fks[0]["options"].get("ondelete"), "CASCADE")
        self.assertEqual([i["name"] for i in insp.get_indexes("sa_books")], ["sa_books_title"])
        self.assertEqual(
            [u["column_names"] for u in insp.get_unique_constraints("sa_authors")], [["name"]]
        )
        checks = insp.get_check_constraints("sa_books")
        self.assertEqual([c["name"] for c in checks], ["sa_books_pages_positive"])
        # A whole table reflected back can be used.
        meta = sa.MetaData()
        books = sa.Table("sa_books", meta, autoload_with=self.engine)
        self.assertIn("author_id", books.c)

    def test_text_that_looks_like_a_placeholder_is_left_alone(self) -> None:
        with self.engine.connect() as conn:
            self.assertEqual(conn.exec_driver_sql("SELECT '10:30'").scalar(), "10:30")
            self.assertEqual(conn.scalar(select(sa.literal_column("'a:1'"), sa.literal(5))), "a:1")
        with Session(self.engine) as session:
            session.add(Plain(id=900, name="meet at 10:30, room :2"))
            session.commit()
            self.assertEqual(
                session.scalar(select(Plain.name).where(Plain.id == 900)), "meet at 10:30, room :2"
            )

    def test_check_constraints_belong_to_their_table(self) -> None:
        with self.engine.begin() as conn:
            conn.exec_driver_sql(
                "CREATE TABLE IF NOT EXISTS sa_check_other (v INT, CONSTRAINT sa_other_v CHECK (v < 9))"
            )
        insp = inspect(self.engine)
        self.assertEqual(
            [c["name"] for c in insp.get_check_constraints("sa_check_other")], ["sa_other_v"]
        )
        self.assertNotIn("sa_other_v", [c["name"] for c in insp.get_check_constraints("sa_books")])

    def test_which_errors_mean_a_lost_connection(self) -> None:
        import nusadb

        dialect = self.engine.dialect
        lost = nusadb.connection.from_sqlstate("08006", "connection failure")
        shutdown = nusadb.connection.from_sqlstate("57P01", "terminating connection")
        duplicate = nusadb.connection.from_sqlstate("23505", "duplicate key")
        conflict = nusadb.connection.from_sqlstate("40001", "could not serialize")
        self.assertTrue(dialect.is_disconnect(lost, None, None))
        self.assertTrue(dialect.is_disconnect(shutdown, None, None))
        self.assertFalse(dialect.is_disconnect(duplicate, None, None))
        self.assertFalse(dialect.is_disconnect(conflict, None, None))
        self.assertTrue(dialect.is_disconnect(nusadb.OperationalError("server closed"), None, None))
        self.assertFalse(
            dialect.is_disconnect(nusadb.TransactionRolledBack("rolled back"), None, None)
        )
        self.assertTrue(
            dialect.is_disconnect(nusadb.InterfaceError("connection is closed"), None, None)
        )
        # A driver error on a connection that is still in step is not a lost connection.
        with self.engine.connect() as conn:
            raw = conn.connection.dbapi_connection
            failure = nusadb.OperationalError("COPY source read failed")
            self.assertFalse(dialect.is_disconnect(failure, raw, None))
            raw._fail()
            self.assertTrue(dialect.is_disconnect(failure, raw, None))
            conn.invalidate()

    def test_views_and_schemas(self) -> None:
        # Creating a schema needs the CREATEDB attribute, which the superuser has.
        admin = nusadb.connect(port=self.server.port, user="nusadb-root", password=None)
        try:
            admin.cursor().execute("CREATE SCHEMA IF NOT EXISTS sa_other")
            admin.cursor().execute("CREATE TABLE IF NOT EXISTS sa_other.t (id INT PRIMARY KEY)")
            # information_schema lists only what the inspecting role may use.
            admin.cursor().execute("GRANT USAGE ON SCHEMA sa_other TO PUBLIC")
            admin.cursor().execute("GRANT SELECT ON sa_other.t TO PUBLIC")
        finally:
            admin.close()
        with self.engine.begin() as conn:
            conn.exec_driver_sql("CREATE OR REPLACE VIEW sa_view AS SELECT id FROM sa_plain")
        insp = inspect(self.engine)
        self.assertIn("sa_other", insp.get_schema_names())
        self.assertEqual(insp.get_table_names(schema="sa_other"), ["t"])
        self.assertTrue(insp.has_table("t", schema="sa_other"))
        self.assertFalse(insp.has_table("t"))
        self.assertIn("sa_view", insp.get_view_names())
        self.assertIn("sa_plain", insp.get_view_definition("sa_view"))

    def test_isolation_levels_and_autocommit(self) -> None:
        with self.engine.connect().execution_options(isolation_level="SERIALIZABLE") as conn:
            self.assertEqual(
                conn.exec_driver_sql("SHOW transaction_isolation").scalar(), "serializable"
            )
            self.assertEqual(conn.get_isolation_level(), "SERIALIZABLE")
        with self.engine.connect() as conn:
            self.assertEqual(conn.get_isolation_level(), "READ COMMITTED")
        auto = self.engine.execution_options(isolation_level="AUTOCOMMIT")
        with auto.connect() as conn:
            conn.execute(sa.insert(Plain).values(id=500, name="auto"))
            # No commit: in autocommit mode the insert has already been saved.
        with Session(self.engine) as session:
            self.assertIsNotNone(session.get(Plain, 500))

    def superuser_engine(self) -> Any:
        """An engine that may create schemas."""
        url = f"nusadb://nusadb-root@127.0.0.1:{self.server.port}/nusadb"
        engine = create_engine(url)
        self.addCleanup(engine.dispose)
        return engine

    def test_limit_and_offset_belong_to_each_execution(self) -> None:
        # One compiled statement serves every page: the values must not be those of the first one.
        for engine in (self.engine, create_engine(_server_url(self.server))):
            with Session(engine) as session, session.begin():
                session.execute(sa.delete(Plain))
                session.add_all(Plain(id=n, name=str(n)) for n in range(1, 10))
            query = select(Plain.id).order_by(Plain.id)
            with engine.connect() as conn:
                pages = [conn.scalars(query.limit(3).offset(n)).all() for n in (0, 3, 6)]
                self.assertEqual(pages, [[1, 2, 3], [4, 5, 6], [7, 8, 9]])
                self.assertEqual(
                    [len(conn.execute(query.limit(n)).all()) for n in (1, 5, 2)], [1, 5, 2]
                )
                self.assertEqual([conn.scalar(query.offset(n)) for n in (4, 0)], [5, 1])
                self.assertEqual([len(conn.execute(query.fetch(n)).all()) for n in (2, 6)], [2, 6])
                self.assertEqual(conn.scalars(query.fetch(2).offset(5)).all(), [6, 7])
                named = query.limit(sa.bindparam("n")).offset(sa.bindparam("skip"))
                self.assertEqual(conn.scalars(named, {"n": 2, "skip": 1}).all(), [2, 3])
                self.assertEqual(conn.scalars(named, {"n": 1, "skip": 4}).all(), [5])
                for n in (2, 4):
                    inner = query.limit(n).subquery()
                    self.assertEqual(conn.scalar(select(func.count()).select_from(inner)), n)
                    both = sa.union_all(query.limit(n).subquery().select(), select(Plain.id))
                    self.assertEqual(len(conn.execute(both).all()), n + 9)
                    self.assertEqual(len(conn.execute(sa.union(query, query).limit(n)).all()), n)
            engine.dispose()
        literal = str(query.limit(3).compile(self.engine, compile_kwargs={"literal_binds": True}))
        self.assertTrue(literal.endswith("LIMIT 3"), literal)

    def test_row_locks(self) -> None:
        with Session(self.engine) as session, session.begin():
            session.execute(sa.delete(Plain))
            session.add_all(Plain(id=n, name=str(n)) for n in (1, 2, 3))
        query = select(Plain.id).order_by(Plain.id)
        with self.engine.connect() as holder, self.engine.connect() as other:
            holder.execute(query.where(Plain.id == 1).with_for_update())
            free = other.scalars(query.with_for_update(skip_locked=True)).all()
            self.assertEqual(free, [2, 3])
            other.rollback()
            with self.assertRaisesRegex(sa.exc.DBAPIError, "could not obtain lock"):
                other.execute(query.with_for_update(nowait=True))
            other.rollback()
            holder.rollback()
            # A shared lock lets another one in.
            holder.execute(query.with_for_update(read=True))
            shared = other.scalars(query.with_for_update(read=True, nowait=True, of=Plain)).all()
            self.assertEqual(shared, [1, 2, 3])
        with self.assertRaisesRegex(sa.exc.CompileError, "key_share"):
            str(query.with_for_update(key_share=True).compile(self.engine))

    def test_distinct_on(self) -> None:
        with Session(self.engine) as session, session.begin():
            session.execute(sa.delete(Plain))
            session.add_all(Plain(id=n, name="ab"[n % 2]) for n in (1, 2, 3, 4))
            query = select(Plain.name, Plain.id).order_by(Plain.name, Plain.id)
            rows = session.execute(query.distinct(Plain.name))
            self.assertEqual([tuple(r) for r in rows], [("a", 2), ("b", 1)])

    def test_identity_options(self) -> None:
        engine = self.superuser_engine()
        with engine.begin() as conn:
            conn.execute(sa.text("CREATE SCHEMA IF NOT EXISTS sa_ident"))
        meta = sa.MetaData()
        for schema in (None, "sa_ident"):
            for name in ("ident", "Odd Name"):
                sa.Table(
                    name,
                    meta,
                    Column("Id", Integer, sa.Identity(start=100, increment=10), primary_key=True),
                    Column("n", Integer),
                    schema=schema,
                )
        plain = sa.Table(
            "ident_plain",
            meta,
            Column("id", Integer, sa.Identity(), primary_key=True),
            Column("n", Integer),
        )
        meta.create_all(engine)
        with engine.begin() as conn:
            for table in meta.tables.values():
                ids = [
                    conn.scalar(table.insert().returning(table.c[0]), {"n": n}) for n in range(3)
                ]
                self.assertEqual(ids, [1, 2, 3] if table is plain else [100, 110, 120], table)
        meta.drop_all(engine)

        # A mock engine writes the script without a connection.
        script = []
        mock = sa.create_mock_engine(
            "nusadb://", lambda s, *a, **k: script.append(str(s.compile(dialect=mock.dialect)))
        )
        meta.create_all(mock, checkfirst=False)
        self.assertIn(
            'ALTER SEQUENCE "Odd Name_Id_seq" INCREMENT BY 10 START WITH 100 RESTART WITH 100',
            script,
        )

    def test_insert_on_conflict(self) -> None:
        from nusadb.sqlalchemy import insert

        table = Author.__table__
        with self.engine.begin() as conn:
            conn.execute(table.insert(), [{"id": 1, "name": "ann"}, {"id": 2, "name": "bob"}])
            skip = insert(Author).values(name="ann")
            for stmt in (
                skip.on_conflict_do_nothing(),
                skip.on_conflict_do_nothing(index_elements=["name"]),
                skip.on_conflict_do_nothing(index_elements=[Author.name]),
                skip.on_conflict_do_nothing(constraint="sa_authors_name_key"),
            ):
                self.assertEqual(conn.execute(stmt).rowcount, 0)
            # The same shape with other values must not reuse the first ones.
            for new in ("anna", "a'n\\e", "anne"):
                stmt = insert(Author).values(id=1, name="x")
                stmt = stmt.on_conflict_do_update(index_elements=["id"], set_={"name": new})
                self.assertEqual(conn.scalar(stmt.returning(table.c.name)), new)
            stmt = insert(Author).on_conflict_do_update(
                index_elements=[Author.id],
                set_={Author.name: insert(Author).excluded.name},
                where=Author.id > 1,
            )
            conn.execute(
                stmt, [{"id": 1, "name": "no"}, {"id": 2, "name": "bo"}, {"id": 3, "name": "cy"}]
            )
            rows = conn.execute(select(table).order_by(table.c.id)).all()
            self.assertEqual([tuple(r) for r in rows], [(1, "anne"), (2, "bo"), (3, "cy")])
            stamp = dt.datetime(2024, 5, 6, 7, 8, 9, tzinfo=dt.timezone.utc)
            conn.execute(sa.insert(Book).values(id=1, author_id=1, title="t", pages=1))
            book = insert(Book).values(id=1, author_id=1, title="t", pages=1)
            new = {
                "pages": Book.pages + 4,
                "price": Decimal("1.25"),
                "added": stamp,
                "in_print": False,
                "cover": b"\x00\xff'",
                "meta": {"k": "it's"},
                "ref": uuid.UUID(int=5),
                "published": dt.date(2024, 5, 6),
                "mood": Mood.sad,
            }
            conn.execute(
                book.on_conflict_do_update(index_elements=["id"], set_=new, where=Book.pages < 5)
            )
            row = conn.execute(select(*[Book.__table__.c[k] for k in new])).one()
            self.assertEqual(tuple(row), (5, *list(new.values())[1:]))
            with self.assertRaisesRegex(sa.exc.CompileError, "nope"):
                conn.execute(skip.on_conflict_do_update(index_elements=["id"], set_={"nope": 1}))
        with self.assertRaises(ValueError):
            skip.on_conflict_do_update(set_={"name": "x"})
        with self.assertRaises(sa.exc.InvalidRequestError):
            skip.on_conflict_do_nothing().on_conflict_do_nothing()

    def test_update_from_and_delete_using(self) -> None:
        with Session(self.engine) as session, session.begin():
            session.add(
                Author(id=1, name="ann", books=[Book(title="a", pages=1), Book(title="b", pages=2)])
            )
            session.flush()
            done = session.execute(
                sa.update(Book)
                .values(title=Author.name)
                .where(Book.author_id == Author.id, Book.pages == 1)
            )
            self.assertEqual(done.rowcount, 1)
            self.assertEqual(
                session.scalars(select(Book.title).order_by(Book.pages)).all(), ["ann", "b"]
            )
            gone = session.execute(
                sa.delete(Book).where(
                    Book.author_id == Author.id, Author.name == "ann", Book.pages == 2
                )
            )
            self.assertEqual(gone.rowcount, 1)

    def test_regular_expressions(self) -> None:
        text = sa.literal("Nusa db")
        with self.engine.connect() as conn:
            row = conn.execute(
                select(
                    text.regexp_match("^nusa"),
                    text.regexp_match("^nusa", flags="i"),
                    ~text.regexp_match("^Nusa"),
                    text.regexp_replace("[a-z]", "x"),
                    text.regexp_replace("[a-z]", "x", flags="g"),
                )
            ).one()
        self.assertEqual(tuple(row), (False, True, False, "Nxsa db", "Nxxx xx"))
        with self.assertRaises(sa.exc.CompileError):
            str(select(text.regexp_match("a", flags="s")).compile(self.engine))

    def test_arrays(self) -> None:
        from nusadb.sqlalchemy import ARRAY

        meta = sa.MetaData()
        table = sa.Table(
            "sa_arrays", meta, Column("id", Integer, primary_key=True), Column("tags", ARRAY(Text))
        )
        meta.create_all(self.engine)
        with self.engine.begin() as conn:
            conn.execute(table.insert(), [{"tags": ["a", "b", "c"]}, {"tags": ["c"]}])
            tags = table.c.tags
            self.assertEqual(conn.scalars(select(tags[1]).order_by(table.c.id)).all(), ["a", "c"])
            self.assertEqual(conn.scalar(select(tags[2:3]).order_by(table.c.id)), ["b", "c"])
            ids = lambda where: conn.scalars(
                select(table.c.id).where(where).order_by(table.c.id)
            ).all()  # noqa: E731
            self.assertEqual(ids(tags.contains(["a"])), [1])
            self.assertEqual(ids(tags.contained_by(["c", "d"])), [2])
            self.assertEqual(ids(tags.overlap(["c"])), [1, 2])
            self.assertEqual(ids(tags[1] == "c"), [2])
            self.assertEqual(
                conn.scalar(
                    select(
                        sa.literal(1, Integer).op("=")(sa.any_(sa.literal([1, 2], ARRAY(Integer))))
                    )
                ),
                True,
            )
        reflected = inspect(self.engine).get_columns("sa_arrays")[1]["type"]
        self.assertIsInstance(reflected, ARRAY)
        self.assertIsInstance(reflected.item_type, Text)
        meta.drop_all(self.engine)

    def test_intervals(self) -> None:
        from nusadb.sqlalchemy import INTERVAL

        meta = sa.MetaData()
        hour = dt.timedelta(hours=1)
        table = sa.Table(
            "sa_intervals",
            meta,
            Column("id", Integer, primary_key=True),
            Column("at", DateTime),
            Column("generic", Interval),
            Column("native", INTERVAL),
        )
        meta.create_all(self.engine)
        at = dt.datetime(2024, 1, 1, 12)
        with self.engine.begin() as conn:
            conn.execute(table.insert().values(at=at, generic=hour, native=-hour * 30))
            t = table.c
            row = conn.execute(
                select(
                    t.generic,
                    t.native,
                    t.at + hour,
                    t.at - hour,
                    t.native + hour,
                    t.at + t.native,
                    t.at - t.at,
                )
            ).one()
            self.assertEqual(
                tuple(row),
                (
                    hour,
                    -hour * 30,
                    at + hour,
                    at - hour,
                    -hour * 29,
                    at - hour * 30,
                    dt.timedelta(0),
                ),
            )
            for days, found in ((1, 0), (-2, 1)):
                where = t.at - dt.datetime(2024, 1, 1) > dt.timedelta(days=days)
                self.assertEqual(len(conn.execute(select(t.id).where(where)).all()), found)
            self.assertEqual(conn.scalar(select(t.id).where(t.generic == hour, t.native < hour)), 1)
            literal = select(t.at + hour).compile(
                self.engine, compile_kwargs={"literal_binds": True}
            )
            self.assertEqual(conn.exec_driver_sql(str(literal)).scalar(), at + hour)
        # The generic type keeps the column 0.1.2 made; a server INTERVAL is reflected as one.
        kinds = {
            c["name"]: type(c["type"]) for c in inspect(self.engine).get_columns("sa_intervals")
        }
        self.assertEqual((kinds["generic"], kinds["native"]), (sa.TIMESTAMP, INTERVAL))
        meta.drop_all(self.engine)

    def test_sequences_run_directly(self) -> None:
        with self.engine.begin() as conn:
            sequence = sa.Sequence("sa Direct", start=50, increment=5)
            sequence.create(conn)
            self.assertEqual([conn.scalar(sequence) for _ in range(2)], [50, 55])
            self.assertEqual(conn.scalar(select(sequence.next_value())), 60)
            sequence.drop(conn)
            # An optional sequence gives way to the identity column the server has.
            meta = sa.MetaData()
            key = Column("id", Integer, sa.Sequence("sa_opt", optional=True), primary_key=True)
            table = sa.Table("sa_optional", meta, key, Column("n", Integer))
            table.create(conn)
            self.assertEqual(conn.execute(table.insert().values(n=5)).inserted_primary_key[0], 1)
            table.drop(conn)

    def test_uuid_kept_as_text(self) -> None:
        meta = sa.MetaData()
        table = sa.Table("sa_uuid", meta, Column("id", Uuid(native_uuid=False), primary_key=True))
        meta.create_all(self.engine)
        value = uuid.uuid4()
        with self.engine.begin() as conn:
            conn.execute(table.insert().values(id=value))
            self.assertEqual(conn.scalar(select(table.c.id).where(table.c.id == value)), value)
        meta.drop_all(self.engine)

    def test_computed_columns_are_reflected(self) -> None:
        meta = sa.MetaData()
        sa.Table(
            "sa_computed",
            meta,
            Column("id", Integer, primary_key=True),
            Column("a", Integer),
            Column("b", Integer, sa.Computed("a * 2")),
        )
        meta.create_all(self.engine)
        column = inspect(self.engine).get_columns("sa_computed")[2]
        self.assertEqual(column["computed"], {"sqltext": "a * 2", "persisted": True})
        self.assertIsNone(column["default"])
        meta.drop_all(self.engine)

    def test_tables_in_another_schema(self) -> None:
        engine = self.superuser_engine()
        with engine.begin() as conn:
            conn.execute(sa.text("CREATE SCHEMA IF NOT EXISTS sa_twin"))
        meta = sa.MetaData()
        here = sa.Table(
            "sa_same", meta, Column("id", Integer, primary_key=True), Column("n", Integer)
        )
        there = sa.Table(
            "sa_same",
            meta,
            Column("id", Integer, primary_key=True),
            Column("n", Integer),
            schema="sa_twin",
        )
        meta.create_all(engine)
        with engine.begin() as conn:
            self.assertEqual(conn.scalar(there.insert().returning(there.c.id), {"n": 5}), 1)
            conn.execute(here.insert().values(n=5))
            joined = select(here.c.id, there.c.n).join(there, here.c.n == there.c.n)
            self.assertEqual(tuple(conn.execute(joined).one()), (1, 5))
            conn.execute(there.update().values(n=6).where(there.c.id == 1))
            self.assertEqual(conn.scalar(select(there.c.n).where(there.c.n > 5)), 6)
            self.assertEqual(conn.execute(there.delete().where(there.c.n == 6)).rowcount, 1)
            self.assertEqual(conn.scalar(select(here.c.n)), 5)
        moved = engine.execution_options(schema_translate_map={None: "sa_twin"})
        with moved.begin() as conn:
            conn.execute(here.insert().values(n=9))
            self.assertEqual(conn.scalars(select(here.c.n)).all(), [9])
        meta.drop_all(engine)

    def test_insert_from_select(self) -> None:
        with self.engine.begin() as conn:
            conn.execute(sa.delete(Plain))
            conn.execute(sa.insert(Plain), [{"id": 1, "name": "a"}, {"id": 2, "name": "it's"}])
            for start, name, step in ((1, "a", 10), (2, "it's", 20)):
                source = select(Plain.id + step, Plain.name).where(
                    Plain.id == start, Plain.name == name
                )
                conn.execute(sa.insert(Plain).from_select(["id", "name"], source))
            rows = conn.execute(select(Plain.id, Plain.name).order_by(Plain.id)).all()
        self.assertEqual([tuple(r) for r in rows], [(1, "a"), (2, "it's"), (11, "a"), (22, "it's")])

    def test_results_stream_from_the_server(self) -> None:
        with Session(self.engine) as session, session.begin():
            session.execute(sa.delete(Plain))
            session.execute(sa.insert(Plain), [{"id": n, "name": str(n)} for n in range(1000)])
        query = select(Plain.id).order_by(Plain.id)
        with self.engine.connect() as conn:
            result = conn.execution_options(stream_results=True).execute(query)
            self.assertEqual(result.fetchmany(3), [(0,), (1,), (2,)])
            # A cursor is open on the server, and not everything has been fetched.
            self.assertEqual(type(result.cursor).__name__, "_StreamCursor")
            self.assertLess(result.cursor._cursor.rowcount, 1000)
            self.assertEqual(result.scalars().all(), list(range(3, 1000)))
            # What the server cannot declare a cursor for is read whole, as before.
            for other in (sa.union_all(query, query), select(query.cte())):
                self.assertEqual(len(conn.execute(other).all()) % 1000, 0)
            conn.execute(sa.update(Plain).values(name="x").where(Plain.id == 1))
        with self.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            result = conn.execution_options(yield_per=10).execute(query)
            self.assertEqual(sum(len(part) for part in result.partitions()), 1000)
        with Session(self.engine) as session:
            found = session.scalars(
                select(Plain).order_by(Plain.id).execution_options(yield_per=50)
            )
            self.assertEqual([p.id for p in found], list(range(1000)))

    def test_two_phase_commit(self) -> None:
        with self.engine.begin() as conn:
            conn.execute(sa.delete(Plain))
        count = select(func.count()).select_from(Plain)
        for n, (prepare, commit) in enumerate(
            [(True, True), (True, False), (False, True), (False, False)]
        ):
            with self.engine.connect() as conn, self.engine.connect() as other:
                before = other.scalar(count)
                tx = conn.begin_twophase()
                conn.execute(sa.insert(Plain).values(id=n, name="x"))
                if prepare:
                    tx.prepare()
                    self.assertIn(tx.xid, other.recover_twophase())
                tx.commit() if commit else tx.rollback()
                self.assertEqual(other.scalar(count), before + commit)
        with self.engine.connect() as conn, self.engine.connect() as other:
            tx = conn.begin_twophase()
            conn.execute(sa.insert(Plain).values(id=50, name="x"))
            tx.prepare()
            other.commit_prepared(tx.xid, recover=True)
            self.assertNotIn(tx.xid, other.recover_twophase())
            self.assertIsNotNone(other.scalar(select(Plain.id).where(Plain.id == 50)))
            conn.invalidate()

    def test_a_lost_connection_is_replaced(self) -> None:
        with self.engine.connect() as conn:
            conn.exec_driver_sql("SELECT 1")
            raw = conn.connection.dbapi_connection
        raw._sock.close()  # the pooled connection's socket dies behind the pool's back
        with self.engine.connect() as conn:
            self.assertEqual(conn.exec_driver_sql("SELECT 41 + 1").scalar(), 42)


@unittest.skipUnless(HAVE_SQLALCHEMY and HAVE_GREENLET, "SQLAlchemy asyncio not installed")
class SqlAlchemyAsyncTests(unittest.IsolatedAsyncioTestCase):
    server: _Server

    @classmethod
    def setUpClass(cls) -> None:
        cls.server = _Server()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.stop()

    async def test_orm_through_the_asyncio_dialect(self) -> None:
        from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

        engine = create_async_engine(_server_url(self.server, "nusadb+asyncio"))
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with AsyncSession(engine, expire_on_commit=False) as session:
                author = Author(
                    name="async", books=[Book(title="a", pages=1, price=Decimal("1.10"))]
                )
                session.add(author)
                await session.commit()
                self.assertIsNotNone(author.id)
                titles = (await session.scalars(select(Book.title))).all()
                self.assertEqual(titles, ["a"])
                price = await session.scalar(select(Book.price))
                self.assertEqual(price, Decimal("1.10"))
                await session.execute(sa.update(Book).values(pages=5))
                await session.rollback()
                self.assertEqual(await session.scalar(select(Book.pages)), 1)
            async with engine.connect() as conn:
                tables = await conn.run_sync(lambda c: inspect(c).get_table_names())
                self.assertIn("sa_books", tables)
            auto = engine.execution_options(isolation_level="AUTOCOMMIT")
            async with auto.connect() as conn:
                await conn.execute(sa.insert(Plain).values(id=1, name="auto"))
            async with AsyncSession(engine) as session:
                self.assertIsNotNone(await session.get(Plain, 1))
        finally:
            await engine.dispose()

    async def test_paging_streaming_and_two_phase_commit(self) -> None:
        from sqlalchemy.ext.asyncio import create_async_engine

        engine = create_async_engine(_server_url(self.server, "nusadb+asyncio"))
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
                await conn.execute(sa.delete(Plain))
                await conn.execute(sa.insert(Plain), [{"id": n, "name": "x"} for n in range(500)])
            query = select(Plain.id).order_by(Plain.id)
            async with engine.connect() as conn:
                pages = [(await conn.scalars(query.limit(2).offset(n))).all() for n in (0, 2)]
                self.assertEqual(pages, [[0, 1], [2, 3]])
                self.assertEqual(len((await conn.execute(query)).all()), 500)
                async with conn.stream(query) as result:
                    rows = [row.id async for row in result]
                self.assertEqual(rows, list(range(500)))
            async with engine.connect() as conn:

                def prepared(sync: Any) -> None:
                    tx = sync.begin_twophase()
                    sync.execute(sa.insert(Plain).values(id=900, name="x"))
                    tx.prepare()
                    tx.commit()

                await conn.run_sync(prepared)
                self.assertEqual(await conn.scalar(select(func.max(Plain.id))), 900)
        finally:
            await engine.dispose()


if __name__ == "__main__":
    unittest.main()
