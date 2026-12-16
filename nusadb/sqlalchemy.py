"""SQLAlchemy dialects for NusaDB: ``nusadb://`` on the blocking driver and ``nusadb+asyncio://``
on :mod:`nusadb.aio` for :mod:`sqlalchemy.ext.asyncio`.

Installing the package registers both through the ``sqlalchemy.dialects`` entry points::

    from sqlalchemy import create_engine
    engine = create_engine("nusadb://app:secret@127.0.0.1:5678/sales")

    from sqlalchemy.ext.asyncio import create_async_engine
    engine = create_async_engine("nusadb+asyncio://app:secret@127.0.0.1:5678/sales")

Besides the dialects this module has :func:`insert` (``ON CONFLICT``) and :class:`ARRAY` (the
array operators)::

    from nusadb.sqlalchemy import ARRAY, insert

URL query keys (``statement_timeout``, ``connect_timeout``, ``keepalive``, ``tls``, ``tls_ca``,
``tls_cert``, ``tls_key``) are those of :mod:`nusadb.dsn`. ``isolation_level`` (including
``"AUTOCOMMIT"``) works on the engine and per connection through ``execution_options``.

Requires SQLAlchemy 2.0.25 or newer; the asyncio dialect also needs ``greenlet``.
"""

from __future__ import annotations

import datetime
import inspect
import itertools
import re
from collections import deque
from typing import Any, Deque, Dict, List, Optional, Sequence, Tuple

from sqlalchemy import event, exc, schema, sql
from sqlalchemy import pool as sa_pool
from sqlalchemy import types as sqltypes
from sqlalchemy.engine import Connection, default, reflection
from sqlalchemy.sql import coercions, compiler, elements, operators, roles
from sqlalchemy.sql import util as sql_util
from sqlalchemy.sql.base import _exclusive_against, _generative
from sqlalchemy.sql.cache_key import NO_CACHE
from sqlalchemy.sql.dml import Insert as _StandardInsert
from sqlalchemy.sql.expression import alias
from sqlalchemy.sql.sqltypes import _AbstractInterval
from sqlalchemy.sql.type_api import NULLTYPE
from sqlalchemy.sql.visitors import InternalTraversal
from sqlalchemy.util import memoized_property

import nusadb
from nusadb.exceptions import InterfaceError, OperationalError, TransactionRolledBack

__all__ = ["ARRAY", "INTERVAL", "Insert", "NusaDialect", "NusaDialect_asyncio", "insert"]

_ISOLATION_LEVELS = ["READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"]

# information_schema.columns.column_default of a generated column: this mark, then the expression.
_GENERATED = "\x00generated:"
# The default of an identity or SERIAL column.
_NEXTVAL = re.compile(r"^nextval\('((?:[^']|'')+)'\)$")
# What the server takes in DECLARE: a SELECT without WITH or set operations. A statement with one
# of these words anywhere, be it in a literal, is read whole instead.
_SELECT = re.compile(r"\s*SELECT\b", re.IGNORECASE)
_NOT_STREAMABLE = re.compile(r"\b(?:WITH|UNION|INTERSECT|EXCEPT|INTO)\b", re.IGNORECASE)


# --- INSERT ... ON CONFLICT ---


class _OnConflict(elements.ClauseElement):
    """The ``ON CONFLICT`` clause of an :class:`Insert`."""

    __visit_name__ = "nusa_on_conflict"
    stringify_dialect = "nusadb"

    _traverse_internals = [
        ("constraint", InternalTraversal.dp_string),
        ("index_elements", InternalTraversal.dp_multi_list),
        ("index_where", InternalTraversal.dp_clauseelement),
        ("update", InternalTraversal.dp_boolean),
        ("set_", InternalTraversal.dp_dml_values),
        ("where", InternalTraversal.dp_clauseelement),
    ]

    def __init__(
        self,
        constraint: Any,
        index_elements: Any,
        index_where: Any,
        update: bool = False,
        set_: Any = None,
        where: Any = None,
    ) -> None:
        if constraint is not None and index_elements is not None:
            raise ValueError("'constraint' and 'index_elements' are mutually exclusive")
        if constraint is not None and not isinstance(constraint, str):
            # An Index, or a constraint without a name, is matched by its columns.
            name = None if isinstance(constraint, schema.Index) else constraint.name
            if name is None:
                index_elements = (
                    constraint.expressions
                    if isinstance(constraint, schema.Index)
                    else constraint.columns
                )
            constraint = name
        if update and constraint is None and index_elements is None:
            raise ValueError("on_conflict_do_update needs 'constraint' or 'index_elements'")
        self.constraint = None if constraint is None else str(constraint)
        self.index_elements = (
            None
            if index_elements is None
            else [coercions.expect(roles.DDLConstraintColumnRole, c) for c in index_elements]
        )
        self.index_where = (
            None if index_where is None else coercions.expect(roles.WhereHavingRole, index_where)
        )
        self.update = update
        if update:
            set_ = dict(set_ or {})
            if not set_:
                raise ValueError("'set_' must be a dictionary of the columns to update, not empty")
            set_ = {
                coercions.expect(roles.DMLColumnRole, key): coercions.expect(
                    roles.ExpressionElementRole, value, type_=NULLTYPE, is_crud=True
                )
                for key, value in set_.items()
            }
        self.set_ = set_
        self.where = None if where is None else coercions.expect(roles.WhereHavingRole, where)

    def _gen_cache_key(self, anon_map: Any, bindparams: Any) -> Any:
        # Values are written into the text of this clause, so a statement with one is compiled for
        # each execution. Without any (`excluded` columns only) it is cached as usual.
        found: List[Any] = []
        key = super()._gen_cache_key(anon_map, found)
        if found:
            anon_map[NO_CACHE] = True
            return None
        return key


class Insert(_StandardInsert):
    """``INSERT`` with NusaDB's ``ON CONFLICT``; made by :func:`insert`."""

    stringify_dialect = "nusadb"
    inherit_cache = True

    @memoized_property
    def excluded(self) -> Any:
        """The columns of the row that was to be inserted, for ``set_`` and ``where``::

        stmt.on_conflict_do_update(index_elements=["id"], set_={"name": stmt.excluded.name})
        """
        return alias(self.table, name="excluded").columns

    _one_on_conflict = _exclusive_against(
        "_post_values_clause",
        msgs={"_post_values_clause": "this Insert already has an ON CONFLICT clause"},
    )

    @_generative
    @_one_on_conflict
    def on_conflict_do_nothing(
        self, constraint: Any = None, index_elements: Any = None, index_where: Any = None
    ) -> Any:
        """Skip a row that breaks a unique key: the named ``constraint`` (or the constraint
        object), the key over ``index_elements``, or any key when neither is given."""
        self._post_values_clause = _OnConflict(constraint, index_elements, index_where)
        return self

    @_generative
    @_one_on_conflict
    def on_conflict_do_update(
        self,
        constraint: Any = None,
        index_elements: Any = None,
        index_where: Any = None,
        set_: Any = None,
        where: Any = None,
    ) -> Any:
        """Update the existing row with ``set_`` instead, where it meets ``where``. ``onupdate``
        defaults of the table's columns are not applied."""
        self._post_values_clause = _OnConflict(
            constraint, index_elements, index_where, True, set_, where
        )
        return self


def insert(table: Any) -> Insert:
    """An ``INSERT`` into ``table`` that also has ``on_conflict_do_nothing`` and
    ``on_conflict_do_update``."""
    return Insert(table)


# --- types ---


class ARRAY(sqltypes.ARRAY):
    """:class:`sqlalchemy.ARRAY` with the server's array operators: ``contains`` (``@>``),
    ``contained_by`` (``<@``) and ``overlap`` (``&&``)."""

    class Comparator(sqltypes.ARRAY.Comparator):
        def contains(self, other: Any, **kwargs: Any) -> Any:
            """Every element of ``other`` is in this array."""
            return self.expr.bool_op("@>")(other)

        def contained_by(self, other: Any) -> Any:
            """Every element of this array is in ``other``."""
            return self.expr.bool_op("<@")(other)

        def overlap(self, other: Any) -> Any:
            """The two arrays have an element in common."""
            return self.expr.bool_op("&&")(other)

    comparator_factory = Comparator


class INTERVAL(_AbstractInterval):
    """The server's ``INTERVAL``, holding ``timedelta`` values.

    :class:`sqlalchemy.Interval` is a ``TIMESTAMP`` column counted from 1970, and stays one: the
    tables made with it would no longer match. Use this type for a column that the server can
    calculate with."""

    __visit_name__ = "INTERVAL"

    @property
    def _type_affinity(self) -> Any:
        return sqltypes.Interval

    def as_generic(self, allow_nulltype: bool = False) -> Any:
        return sqltypes.Interval()

    @property
    def python_type(self) -> Any:
        return datetime.timedelta

    def literal_processor(self, dialect: Any) -> Any:
        def process(value: Any) -> str:
            micros = (value.days * 86400 + value.seconds) * 1000000 + value.microseconds
            sign, micros = ("-", -micros) if micros < 0 else ("", micros)
            return f"INTERVAL '{sign}{micros // 1000000}.{micros % 1000000:06d} seconds'"

        return process


class _StoredInterval(sqltypes.Interval):
    """:class:`sqlalchemy.Interval`, also reading what the server itself gives as an interval: an
    ``INTERVAL`` column, the difference of two timestamps."""

    cache_ok = True

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        stored = super().result_processor(dialect, coltype)

        def process(value: Any) -> Any:
            if value is None or isinstance(value, datetime.timedelta) or stored is None:
                return value
            return stored(value)

        return process


_TEMPORAL = (sqltypes.DateTime, sqltypes.Date, sqltypes.Time)


def _is_server_interval(expr: Any) -> bool:
    """Whether the server sees ``expr`` as an ``INTERVAL`` (a :class:`sqlalchemy.Interval` column
    is a ``TIMESTAMP`` to it)."""
    while isinstance(expr, elements.Grouping):
        expr = expr.element
    if isinstance(expr.type, INTERVAL):
        return True
    return (
        isinstance(expr, elements.BinaryExpression)
        and expr.operator is operators.sub
        and issubclass(expr.left.type._type_affinity, _TEMPORAL)
        and issubclass(expr.right.type._type_affinity, _TEMPORAL)
    )


class _NusaTypeCompiler(compiler.GenericTypeCompiler):
    """DDL type names the server reads."""

    def visit_string(self, type_: Any, **kw: Any) -> str:
        return f"VARCHAR({type_.length})" if type_.length else "TEXT"

    def visit_unicode(self, type_: Any, **kw: Any) -> str:
        return self.visit_string(type_, **kw)

    def visit_text(self, type_: Any, **kw: Any) -> str:
        return "TEXT"

    visit_unicode_text = visit_text

    def visit_boolean(self, type_: Any, **kw: Any) -> str:
        return "BOOLEAN"

    def visit_float(self, type_: Any, **kw: Any) -> str:
        return "DOUBLE PRECISION"

    def visit_double(self, type_: Any, **kw: Any) -> str:
        return "DOUBLE PRECISION"

    def visit_DOUBLE_PRECISION(self, type_: Any, **kw: Any) -> str:  # noqa: N802
        return "DOUBLE PRECISION"

    def visit_datetime(self, type_: Any, **kw: Any) -> str:
        return "TIMESTAMP WITH TIME ZONE" if type_.timezone else "TIMESTAMP"

    def visit_TIMESTAMP(self, type_: Any, **kw: Any) -> str:  # noqa: N802
        return self.visit_datetime(type_, **kw)

    def visit_time(self, type_: Any, **kw: Any) -> str:
        return "TIME WITH TIME ZONE" if type_.timezone else "TIME"

    def visit_large_binary(self, type_: Any, **kw: Any) -> str:
        return "BYTEA"

    def visit_uuid(self, type_: Any, **kw: Any) -> str:
        return "UUID" if type_.native_uuid else "CHAR(32)"

    def visit_UUID(self, type_: Any, **kw: Any) -> str:  # noqa: N802
        return "UUID"

    def visit_JSON(self, type_: Any, **kw: Any) -> str:  # noqa: N802
        return "JSONB"

    def visit_interval(self, type_: Any, **kw: Any) -> str:
        return "INTERVAL"

    visit_INTERVAL = visit_interval  # noqa: N815

    def visit_enum(self, type_: Any, **kw: Any) -> str:
        # Stored as text; SQLAlchemy checks the values on the way in and out.
        length = max((len(v) for v in type_.enums), default=1)
        return f"VARCHAR({length})"

    def visit_ARRAY(self, type_: Any, **kw: Any) -> str:  # noqa: N802
        return self.process(type_.item_type, **kw) + "[]" * (type_.dimensions or 1)


class _NusaBinary(sqltypes.LargeBinary):
    """Bytes; as a literal in the server's hexadecimal form."""

    def literal_processor(self, dialect: Any) -> Any:
        return lambda value: "'\\x%s'::bytea" % bytes(value).hex()


class _NusaJSON(sqltypes.JSON):
    """JSON bound with the driver's JSON type tag; a value the driver already decoded is kept."""

    def bind_processor(self, dialect: Any) -> Any:
        serialize = super().bind_processor(dialect)

        def process(value: Any) -> Any:
            text = serialize(value) if serialize is not None else value
            return None if text is None else nusadb.Json(text, dumps=lambda already: already)

        return process

    def literal_processor(self, dialect: Any) -> Any:
        serialize = super().bind_processor(dialect)

        def process(value: Any) -> str:
            text = serialize(value) if serialize is not None else value
            return "'%s'::jsonb" % text.replace("'", "''")

        return process

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        if coltype == "JSON":
            # The driver decoded it already; a JSON string arrives as a Python `str` and must not be
            # parsed a second time.
            return None
        deserialize = super().result_processor(dialect, coltype)
        if deserialize is None:
            return None

        def process(value: Any) -> Any:
            # A column the server holds as text but the model calls JSON.
            return deserialize(value) if isinstance(value, (str, bytes)) else value

        return process


class _NusaJSONPathType(sqltypes.JSON.JSONPathType):
    """A JSON path (``doc[("a", 1)]``) bound as the text array the ``#>`` operator reads."""

    def bind_processor(self, dialect: Any) -> Any:
        def process(value: Any) -> Any:
            if value is None:
                return None
            parts = ['"%s"' % str(p).replace("\\", "\\\\").replace('"', '\\"') for p in value]
            return "{" + ",".join(parts) + "}"

        return process


class _NusaCompiler(compiler.SQLCompiler):
    """The server's forms of what SQLAlchemy leaves to a dialect.

    ``LIMIT``, ``OFFSET`` and ``FETCH`` take only a constant, so their values are written into the
    text. They are left as placeholders in the compiled statement and filled in at each execution:
    the compiled statement is cached and shared by queries that differ only in those values.
    """

    def _row_count(self, clause: Any, **kw: Any) -> str:
        if not kw.get("literal_binds"):
            kw["literal_execute"] = True
        return self.process(clause, nusa_row_count=True, **kw)

    def limit_clause(self, select: Any, **kw: Any) -> str:
        text = ""
        if select._limit_clause is not None:
            text += " LIMIT " + self._row_count(select._limit_clause, **kw)
        if select._offset_clause is not None:
            text += " OFFSET " + self._row_count(select._offset_clause, **kw)
        return text

    def fetch_clause(self, select: Any, *args: Any, **kw: Any) -> str:
        if not kw.get("literal_binds"):
            kw["literal_execute"] = True
        return super().fetch_clause(select, *args, nusa_row_count=True, **kw)

    def visit_bindparam(self, bindparam: Any, *args: Any, **kw: Any) -> str:
        if kw.pop("nusa_row_count", False) and bindparam.type._isnull:
            # A bare `bindparam("n")`: without a type there is no literal form for its value.
            bindparam = bindparam._with_binary_element_type(sqltypes.Integer())
        if kw.pop("nusa_literals", False) and not bindparam.required:
            kw["literal_binds"] = True
        elif kw.pop("nusa_literal_execute", False) and not kw.get("literal_binds"):
            kw["literal_execute"] = True
        return super().visit_bindparam(bindparam, *args, **kw)

    def visit_insert(self, insert_stmt: Any, *args: Any, **kw: Any) -> str:
        if insert_stmt.select is not None and not self.for_executemany:
            # Nor does the server bind any in INSERT ... SELECT (42P02).
            kw["nusa_literal_execute"] = True
        return super().visit_insert(insert_stmt, *args, **kw)

    def visit_column(self, column: Any, *args: Any, **kw: Any) -> str:
        # The server names a column with its table only, also for a table in another schema. A table
        # of the same name in the default schema is given an alias by SQLAlchemy.
        text = super().visit_column(column, *args, **kw)
        table = column.table
        if table is not None and getattr(table, "named_with_column", False):
            name = self.preparer.schema_for_object(table)
            if name:
                prefix = self.preparer.quote_schema(name) + "."
                if text.startswith(prefix):
                    return text[len(prefix) :]
        return text

    def visit_binary(self, binary: Any, *args: Any, **kw: Any) -> str:
        # A timedelta next to a date, a time or an interval is an INTERVAL, not the TIMESTAMP that
        # `sqlalchemy.Interval` would bind.
        for side, other in (("left", binary.right), ("right", binary.left)):
            value = getattr(binary, side)
            if (
                isinstance(value, elements.BindParameter)
                and isinstance(value.type, sqltypes.Interval)
                and (
                    binary.operator in (operators.add, operators.sub)
                    and issubclass(other.type._type_affinity, _TEMPORAL)
                    or _is_server_interval(other)
                )
            ):
                binary = binary._clone()
                setattr(binary, side, value._with_binary_element_type(INTERVAL()))
        return super().visit_binary(binary, *args, **kw)

    def get_select_precolumns(self, select: Any, **kw: Any) -> str:
        if select._distinct_on:
            on = ", ".join(self.process(col, **kw) for col in select._distinct_on)
            return f"DISTINCT ON ({on}) "
        return super().get_select_precolumns(select, **kw)

    def for_update_clause(self, select: Any, **kw: Any) -> str:
        arg = select._for_update_arg
        if arg.key_share:
            raise exc.CompileError(
                "NusaDB has no FOR NO KEY UPDATE or FOR KEY SHARE: use with_for_update() without "
                "key_share"
            )
        text = " FOR SHARE" if arg.read else " FOR UPDATE"
        if arg.of:
            tables: List[Any] = []
            for item in arg.of:
                for table in sql_util.surface_selectables_only(item):
                    if table not in tables:
                        tables.append(table)
            of_kw = {**kw, "ashint": True, "use_schema": False}
            text += " OF " + ", ".join(self.process(table, **of_kw) for table in tables)
        if arg.nowait:
            text += " NOWAIT"
        if arg.skip_locked:
            text += " SKIP LOCKED"
        return text

    def update_from_clause(
        self, update_stmt: Any, from_table: Any, extra_froms: Any, from_hints: Any, **kw: Any
    ) -> str:
        kw["asfrom"] = True
        return "FROM " + ", ".join(
            t._compiler_dispatch(self, fromhints=from_hints, **kw) for t in extra_froms
        )

    def delete_extra_from_clause(
        self, delete_stmt: Any, from_table: Any, extra_froms: Any, from_hints: Any, **kw: Any
    ) -> str:
        kw["asfrom"] = True
        return "USING " + ", ".join(
            t._compiler_dispatch(self, fromhints=from_hints, **kw) for t in extra_froms
        )

    def visit_nusa_on_conflict(self, clause: Any, **kw: Any) -> str:
        # The server binds no parameters in this clause (42P02), so values are written into it.
        kw["nusa_literals"] = True
        bare = {**kw, "include_table": False, "use_schema": False}
        text = "ON CONFLICT"
        if clause.constraint is not None:
            text += " ON CONSTRAINT " + self.preparer.quote(clause.constraint)
        elif clause.index_elements is not None:
            text += " (%s)" % ", ".join(
                self.preparer.quote(c) if isinstance(c, str) else self.process(c, **bare)
                for c in clause.index_elements
            )
            if clause.index_where is not None:
                text += " WHERE " + self.process(clause.index_where, **bare)
        if not clause.update:
            return text + " DO NOTHING"
        pending = dict(clause.set_)
        value_kw = dict(kw)
        if _HAS_UPSERT_SET:
            value_kw["is_upsert_set"] = True
        assignments = []
        table = self.stack[-1]["selectable"].table
        for column in table.c:
            key: Any = column.key if column.key in pending else column
            if key not in pending:
                continue
            value = pending.pop(key)
            if isinstance(value, elements.BindParameter) and value.type._isnull:
                value = value._with_binary_element_type(column.type)
            assignments.append(
                "%s = %s"
                % (self.preparer.quote(column.name), self.process(value.self_group(), **value_kw))
            )
        if pending:
            names = ", ".join(repr(getattr(k, "name", k)) for k in pending)
            raise exc.CompileError(
                f"ON CONFLICT sets columns {table.name!r} does not have: {names}"
            )
        text += " DO UPDATE SET " + ", ".join(assignments)
        if clause.where is not None:
            text += " WHERE " + self.process(clause.where, **kw)
        return text

    # --- operators ---

    def visit_regexp_match_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        return self._regexp(binary, " ~", kw)

    def visit_not_regexp_match_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        return self._regexp(binary, " !~", kw)

    def _regexp(self, binary: Any, operator: str, kw: Dict[str, Any]) -> str:
        flags = binary.modifiers["flags"]
        if flags not in (None, "i"):
            raise exc.CompileError(
                f"regexp_match on NusaDB takes the flag 'i' only, not {flags!r}; other flags can "
                "start the pattern, as in '(?s)a.b'"
            )
        return self._generate_generic_binary(binary, operator + ("* " if flags else " "), **kw)

    def visit_regexp_replace_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        flags = binary.modifiers["flags"]
        extra = "" if flags is None else ", " + self.render_literal_value(flags, sqltypes.String())
        return "REGEXP_REPLACE(%s, %s%s)" % (
            self.process(binary.left, **kw),
            self.process(binary.right, **kw),
            extra,
        )

    def visit_getitem_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        # In parentheses: `t.tags[1]` would be read as a field of a composite column `t`.
        return "(%s)[%s]" % (self.process(binary.left, **kw), self.process(binary.right, **kw))

    def visit_slice(self, element: Any, **kw: Any) -> str:
        # Spaced, or the colon would run into the `:2` placeholder after it.
        return "%s : %s" % (self.process(element.start, **kw), self.process(element.stop, **kw))

    def visit_array(self, element: Any, **kw: Any) -> str:
        if not element.clauses and not element.type.item_type._isnull:
            kind = self.dialect.type_compiler_instance.process(element.type)
            return f"CAST(ARRAY[] AS {kind})"
        return "ARRAY[%s]" % self.visit_clauselist(element, **kw)

    def visit_empty_set_expr(self, element_types: Any, **kw: Any) -> str:
        process = self.dialect.type_compiler_instance.process
        return "SELECT %s WHERE 1 != 1" % ", ".join(
            "CAST(NULL AS %s)" % process(sqltypes.Integer() if t._isnull else t)
            for t in element_types or [sqltypes.Integer()]
        )

    def _json_access(
        self, binary: Any, operator: Any, as_json: str, as_text: str, _cast_applied: bool, **kw: Any
    ) -> str:
        if not _cast_applied and binary.type._type_affinity is not sqltypes.JSON:
            # `.as_string()`, `.as_integer()`, …: read the element as text, then cast it.
            kw["_cast_applied"] = True
            return self.process(sql.cast(binary, binary.type), **kw)
        kw["eager_grouping"] = True
        return self._generate_generic_binary(binary, as_text if _cast_applied else as_json, **kw)

    def visit_json_getitem_op_binary(
        self, binary: Any, operator: Any, _cast_applied: bool = False, **kw: Any
    ) -> str:
        return self._json_access(binary, operator, " -> ", " ->> ", _cast_applied, **kw)

    def visit_json_path_getitem_op_binary(
        self, binary: Any, operator: Any, _cast_applied: bool = False, **kw: Any
    ) -> str:
        return self._json_access(binary, operator, " #> ", " #>> ", _cast_applied, **kw)

    def visit_sequence(self, seq: Any, **kw: Any) -> str:
        name = self.preparer.format_sequence(seq).replace("'", "''")
        return f"nextval('{name}')"

    def default_from(self) -> str:
        return ""


# SQLAlchemy 2.1 marks the values of an upsert's SET, to tell them from the row's own parameters.
_HAS_UPSERT_SET = (
    "is_upsert_set" in inspect.signature(compiler.SQLCompiler.visit_bindparam).parameters
)


class _NusaDDLCompiler(compiler.DDLCompiler):
    """An integer primary key that autoincrements becomes an identity column."""

    def get_column_specification(self, column: Any, **kw: Any) -> str:
        spec = self.preparer.format_column(column)
        impl = column.type.dialect_impl(self.dialect)
        autoincrement = (
            column is column.table._autoincrement_column
            and column.identity is None
            and isinstance(impl, sqltypes.Integer)
            and (
                column.default is None
                or getattr(column.default, "is_sequence", False) is False
                or column.default.optional
            )
            and column.server_default is None
        )
        spec += " " + self.dialect.type_compiler_instance.process(
            column.type, type_expression=column
        )
        if autoincrement:
            spec += " GENERATED BY DEFAULT AS IDENTITY"
        elif column.identity is not None:
            spec += " " + self.process(column.identity)
        default_sql = self.get_column_default_string(column)
        if default_sql is not None and column.identity is None:
            spec += " DEFAULT " + default_sql
        if column.computed is not None:
            spec += " " + self.process(column.computed)
        if not column.nullable and column.identity is None and not autoincrement:
            spec += " NOT NULL"
        return spec

    def visit_identity_column(self, identity: Any, **kw: Any) -> str:
        # The options are applied once the table exists: see `identity_sequence_sql`.
        return "GENERATED %s AS IDENTITY" % ("ALWAYS" if identity.always else "BY DEFAULT")

    def visit_computed_column(self, generated: Any, **kw: Any) -> str:
        text = super().visit_computed_column(generated, **kw)
        # Stored is the only kind the server has, so it is what an unspecified one means.
        return text + " STORED" if generated.persisted is None else text


def identity_sequence_sql(identity: Any, sequence: str) -> Optional[str]:
    """The ``ALTER SEQUENCE`` that gives ``sequence`` (a quoted name) the options of an
    :class:`sqlalchemy.Identity`, or ``None`` when it has none. ``CREATE TABLE`` does not take
    them: the server ignores a single option and refuses more than one."""
    parts = []
    if identity.increment is not None:
        parts.append(f"INCREMENT BY {int(identity.increment)}")
    if identity.minvalue is not None:
        parts.append(f"MINVALUE {int(identity.minvalue)}")
    elif identity.nominvalue:
        parts.append("NO MINVALUE")
    if identity.maxvalue is not None:
        parts.append(f"MAXVALUE {int(identity.maxvalue)}")
    elif identity.nomaxvalue:
        parts.append("NO MAXVALUE")
    if identity.start is not None:
        parts.append(f"START WITH {int(identity.start)}")
    if identity.cache is not None:
        parts.append(f"CACHE {int(identity.cache)}")
    if identity.cycle is not None:
        parts.append("CYCLE" if identity.cycle else "NO CYCLE")
    if not parts:
        return None
    if identity.start is not None:
        parts.append(f"RESTART WITH {int(identity.start)}")
    return f"ALTER SEQUENCE {sequence} " + " ".join(parts)


def _guessed_identity_sql(table: Any, dialect: Any) -> List[str]:
    """The same for every identity column of ``table``, without a connection to ask for the name of
    the sequence: the server names it ``<table>_<column>_seq``."""
    preparer = dialect.identifier_preparer
    statements = []
    for column in table.columns:
        if column.identity is None:
            continue
        sequence = preparer.quote(f"{table.name}_{column.name}_seq")
        if table.schema:
            sequence = f"{preparer.quote_schema(table.schema)}.{sequence}"
        statement = identity_sequence_sql(column.identity, sequence)
        if statement is not None:
            statements.append(statement)
    return statements


@event.listens_for(schema.Table, "after_create")
def _apply_identity_options(table: Any, connection: Any, **kw: Any) -> None:
    """Give a new table's identity sequences the options declared in its ``Identity`` columns."""
    if connection is None or connection.dialect.name != "nusadb":
        return
    if not isinstance(connection, Connection):
        # A mock engine, which collects the statements: the sequence's name is the usual one.
        for statement in _guessed_identity_sql(table, connection.dialect):
            connection.execute(schema.DDL(statement.replace("%", "%%")))
        return
    columns = [
        c
        for c in table.columns
        if c.identity is not None and identity_sequence_sql(c.identity, "s")
    ]
    if not columns:
        return
    preparer = connection.dialect.identifier_preparer
    translated = (connection.get_execution_options().get("schema_translate_map") or {}).get(
        table.schema, table.schema
    )
    in_schema = translated or connection.exec_driver_sql("SELECT current_schema()").scalar()
    defaults = dict(
        tuple(row)
        for row in connection.exec_driver_sql(
            "SELECT column_name, column_default FROM information_schema.columns "
            "WHERE table_schema = $1 AND table_name = $2",
            (in_schema, table.name),
        )
    )
    for column in columns:
        match = _NEXTVAL.match(str(defaults.get(column.name)))
        if match is None:
            raise exc.InvalidRequestError(
                f"no sequence found behind the identity column {table.name}.{column.name}"
            )
        sequence = match.group(1).replace("''", "'")
        if sequence.startswith(in_schema + "."):
            sequence = sequence[len(in_schema) + 1 :]
        quoted = f"{preparer.quote_schema(in_schema)}.{preparer.quote(sequence)}"
        connection.exec_driver_sql(identity_sequence_sql(column.identity, quoted))


# --- execution ---


class _StreamCursor:
    """A named cursor as SQLAlchemy reads one: the first rows are fetched with ``execute``, since
    the columns of a named cursor are known only from its rows."""

    _FIRST = 100
    _names = itertools.count(1)

    def __init__(self, connection: Any) -> None:
        # In autocommit mode there is no transaction to hold the cursor open.
        self._cursor = connection.cursor(
            name=f"sa_stream_{next(self._names)}", withhold=bool(connection.autocommit)
        )
        self._head: Deque[Any] = deque()
        self.arraysize = 1
        self.rowcount = -1
        self.lastrowid = None

    @property
    def description(self) -> Any:
        return self._cursor.description

    def execute(self, operation: str, parameters: Any = None) -> None:
        self._cursor.execute(operation, parameters)
        self._head = deque(self._cursor.fetchmany(self._FIRST))

    def executemany(self, operation: str, seq_of_parameters: Any) -> None:
        self._cursor.executemany(operation, seq_of_parameters)

    def fetchone(self) -> Any:
        return self._head.popleft() if self._head else self._cursor.fetchone()

    def fetchmany(self, size: Optional[int] = None) -> Any:
        wanted = self.arraysize if size is None else size
        rows = [self._head.popleft() for _ in range(min(wanted, len(self._head)))]
        if len(rows) < wanted:
            rows.extend(self._cursor.fetchmany(wanted - len(rows)))
        return rows

    def fetchall(self) -> Any:
        rows = list(self._head)
        self._head.clear()
        rows.extend(self._cursor.fetchall())
        return rows

    def close(self) -> None:
        self._head.clear()
        self._cursor.close()

    def setinputsizes(self, *args: Any) -> None:
        pass

    def setoutputsize(self, *args: Any) -> None:
        pass


class _NusaExecutionContext(default.DefaultExecutionContext):
    def create_server_side_cursor(self) -> Any:
        statement = self.unicode_statement or ""
        if _SELECT.match(statement) and not _NOT_STREAMABLE.search(statement):
            return _StreamCursor(self._dbapi_connection)
        return self._dbapi_connection.cursor()

    def fire_sequence(self, seq: Any, type_: Any) -> Any:
        name = self.identifier_preparer.format_sequence(seq).replace("'", "''")
        return self._execute_scalar(f"SELECT nextval('{name}')", type_)


class NusaDialect(default.DefaultDialect):
    """The ``nusadb://`` SQLAlchemy dialect, on the blocking :mod:`nusadb` driver."""

    name = "nusadb"
    driver = "nusadb"
    default_paramstyle = "numeric"
    statement_compiler = _NusaCompiler
    ddl_compiler = _NusaDDLCompiler
    execution_ctx_cls = _NusaExecutionContext
    type_compiler_cls = _NusaTypeCompiler
    type_compiler = _NusaTypeCompiler
    supports_statement_cache = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_native_uuid = True
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = True
    supports_default_values = True
    supports_default_metavalue = True
    supports_empty_insert = False
    supports_multivalues_insert = True
    supports_identity_columns = True
    supports_sequences = True
    sequences_optional = True
    postfetch_lastrowid = False
    insert_returning = True
    update_returning = True
    delete_returning = True
    use_insertmanyvalues = True
    insert_executemany_returning = True
    insert_executemany_returning_sort_by_parameter_order = True
    supports_is_distinct_from = True
    supports_server_side_cursors = True
    update_returning_multifrom = True
    delete_returning_multifrom = True
    default_schema_name = "public"
    colspecs = {
        sqltypes.JSON: _NusaJSON,
        sqltypes.JSON.JSONPathType: _NusaJSONPathType,
        sqltypes.Interval: _StoredInterval,
        sqltypes.LargeBinary: _NusaBinary,
    }

    def __init__(
        self,
        json_serializer: Any = None,
        json_deserializer: Any = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._json_serializer = json_serializer
        self._json_deserializer = json_deserializer

    @classmethod
    def import_dbapi(cls) -> Any:
        return nusadb

    @classmethod
    def dbapi(cls) -> Any:  # noqa: D401 - the hook name before SQLAlchemy 2.0
        return nusadb

    def create_connect_args(self, url: Any) -> Tuple[List[Any], Dict[str, Any]]:
        opts: Dict[str, Any] = url.translate_connect_args(username="user", database="database")
        if "port" in opts:
            opts["port"] = int(opts["port"])
        query = dict(url.query)
        if query:
            # The URL's own keys (timeouts, TLS files) are read the way the driver reads them.
            from urllib.parse import urlencode

            from nusadb.dsn import parse_dsn

            parsed = parse_dsn("nusadb://h?" + urlencode(query))
            parsed.pop("host")
            opts.update(parsed)
        # SQLAlchemy manages transactions; AUTOCOMMIT comes through the isolation level.
        opts.setdefault("autocommit", False)
        return ([], opts)

    # SQLAlchemy compiles positional `:1`, `:2`, … (the `numeric` paramstyle); the driver rewrites
    # them to the server's `$1` where they are placeholders, never inside a string or comment.

    def do_begin(self, dbapi_connection: Any) -> None:
        # The driver opens the transaction before the first statement.
        pass

    def do_rollback(self, dbapi_connection: Any) -> None:
        dbapi_connection.rollback()

    def do_commit(self, dbapi_connection: Any) -> None:
        dbapi_connection.commit()

    # --- two-phase commit ---

    def do_begin_twophase(self, connection: Any, xid: Any) -> None:
        connection.connection.tpc_begin(xid)

    def do_prepare_twophase(self, connection: Any, xid: Any) -> None:
        connection.connection.tpc_prepare()

    def do_rollback_twophase(
        self, connection: Any, xid: Any, is_prepared: bool = True, recover: bool = False
    ) -> None:
        self._end_twophase(connection, "tpc_rollback", xid, recover)

    def do_commit_twophase(
        self, connection: Any, xid: Any, is_prepared: bool = True, recover: bool = False
    ) -> None:
        self._end_twophase(connection, "tpc_commit", xid, recover)

    def _end_twophase(self, connection: Any, method: str, xid: Any, recover: bool) -> None:
        dbapi_connection = connection.connection
        if recover:
            # Another connection prepared it; ending it by its id needs no open transaction.
            if dbapi_connection.transaction_status != "idle":
                dbapi_connection.rollback()
            getattr(dbapi_connection, method)(xid)
        else:
            getattr(dbapi_connection, method)()

    def do_recover_twophase(self, connection: Any) -> List[Any]:
        return [str(xid) for xid in connection.connection.tpc_recover()]

    def is_disconnect(self, e: Any, connection: Any, cursor: Any) -> bool:
        if isinstance(e, InterfaceError) and "closed" in str(e):
            return True
        if isinstance(e, OperationalError) and not isinstance(e, TransactionRolledBack):
            if getattr(e, "sqlstate", None) is None:
                # Raised by the driver itself. A lost connection is marked broken or closed; other
                # driver errors (a COPY source failing, say) leave it usable.
                broken = getattr(connection, "broken", None)
                if broken is None:
                    return True
                return bool(broken) or bool(getattr(connection, "closed", False))
            return e.sqlstate.startswith("08") or e.sqlstate in ("57P01", "57P02", "57P03")
        broken = getattr(connection, "broken", False)
        return bool(broken)

    # --- session state ---

    def _run_outside_transaction(self, dbapi_connection: Any, sql: str) -> List[Tuple[Any, ...]]:
        """Run ``sql`` without opening a transaction for it."""
        previous = dbapi_connection.autocommit
        if dbapi_connection.transaction_status == "idle" and not previous:
            dbapi_connection.autocommit = True
        try:
            cur = dbapi_connection.cursor()
            cur.execute(sql)
            return cur.fetchall() if cur.description else []
        finally:
            if dbapi_connection.transaction_status == "idle":
                dbapi_connection.autocommit = previous

    def get_isolation_level_values(self, dbapi_connection: Any) -> List[str]:
        return ["AUTOCOMMIT", *_ISOLATION_LEVELS]

    def get_isolation_level(self, dbapi_connection: Any) -> str:
        if dbapi_connection.autocommit:
            return "AUTOCOMMIT"
        rows = self._run_outside_transaction(dbapi_connection, "SHOW transaction_isolation")
        return str(rows[0][0]).upper()

    def get_default_isolation_level(self, dbapi_conn: Any) -> str:
        rows = self._run_outside_transaction(dbapi_conn, "SHOW default_transaction_isolation")
        return str(rows[0][0]).upper()

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        if level == "AUTOCOMMIT":
            dbapi_connection.autocommit = True
            return
        dbapi_connection.autocommit = False
        self._run_outside_transaction(
            dbapi_connection,
            f"SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {level}",
        )

    def do_ping(self, dbapi_connection: Any) -> bool:
        # Outside a transaction: a ping must not leave one open on a connection being checked out.
        self._run_outside_transaction(dbapi_connection, "SELECT 1")
        return True

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        return bool(dbapi_conn.autocommit)

    def _get_server_version_info(self, connection: Any) -> Tuple[int, ...]:
        text = connection.exec_driver_sql("SELECT version()").scalar() or ""
        match = re.search(r"(\d+)\.(\d+)(?:\.(\d+))?", str(text))
        if match is None:
            return (0, 0)
        return tuple(int(part) for part in match.groups() if part is not None)

    def _get_default_schema_name(self, connection: Any) -> str:
        return str(connection.exec_driver_sql("SELECT current_schema()").scalar())

    # --- reflection ---

    def _rows(self, connection: Any, sql: str, params: Sequence[Any] = ()) -> List[Any]:
        return list(connection.exec_driver_sql(sql, tuple(params)).fetchall())

    def _schema(self, connection: Any, schema: Optional[str]) -> str:
        return schema or self.default_schema_name

    @reflection.cache
    def get_schema_names(self, connection: Any, **kw: Any) -> List[str]:
        rows = self._rows(
            connection,
            "SELECT schema_name FROM information_schema.schemata "
            "WHERE schema_name <> 'information_schema' ORDER BY schema_name",
        )
        return [r[0] for r in rows]

    def has_schema(self, connection: Any, schema_name: str, **kw: Any) -> bool:
        return schema_name in self.get_schema_names(connection, **kw)

    @reflection.cache
    def get_table_names(
        self, connection: Any, schema: Optional[str] = None, **kw: Any
    ) -> List[str]:
        rows = self._rows(
            connection,
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = $1 AND table_type = 'BASE TABLE' ORDER BY table_name",
            [self._schema(connection, schema)],
        )
        return [r[0] for r in rows]

    @reflection.cache
    def get_view_names(self, connection: Any, schema: Optional[str] = None, **kw: Any) -> List[str]:
        rows = self._rows(
            connection,
            "SELECT table_name FROM information_schema.views WHERE table_schema = $1 "
            "ORDER BY table_name",
            [self._schema(connection, schema)],
        )
        return [r[0] for r in rows]

    def get_view_definition(
        self, connection: Any, view_name: str, schema: Optional[str] = None, **kw: Any
    ) -> str:
        rows = self._rows(
            connection,
            "SELECT view_definition FROM information_schema.views "
            "WHERE table_schema = $1 AND table_name = $2",
            [self._schema(connection, schema), view_name],
        )
        if not rows:
            from sqlalchemy.exc import NoSuchTableError

            raise NoSuchTableError(view_name)
        return str(rows[0][0])

    @reflection.cache
    def has_table(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> bool:
        self._ensure_has_table_connection(connection)
        rows = self._rows(
            connection,
            "SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2 "
            "UNION ALL SELECT 1 FROM information_schema.views "
            "WHERE table_schema = $1 AND table_name = $2",
            [self._schema(connection, schema), table_name],
        )
        return bool(rows)

    @reflection.cache
    def get_sequence_names(
        self, connection: Any, schema: Optional[str] = None, **kw: Any
    ) -> List[str]:
        rows = self._rows(
            connection,
            "SELECT sequence_name FROM information_schema.sequences WHERE sequence_schema = $1 "
            "ORDER BY sequence_name",
            [self._schema(connection, schema)],
        )
        return [r[0] for r in rows]

    def has_sequence(
        self, connection: Any, sequence_name: str, schema: Optional[str] = None, **kw: Any
    ) -> bool:
        return sequence_name in self.get_sequence_names(connection, schema, **kw)

    @reflection.cache
    def get_columns(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> List[Dict[str, Any]]:
        rows = self._rows(
            connection,
            "SELECT column_name, data_type, is_nullable, column_default, "
            "character_maximum_length, numeric_precision, numeric_scale "
            "FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 "
            "ORDER BY ordinal_position",
            [self._schema(connection, schema), table_name],
        )
        if not rows:
            from sqlalchemy.exc import NoSuchTableError

            if not self.has_table(connection, table_name, schema):
                raise NoSuchTableError(table_name)
        columns = []
        elements_of = {}
        if any(row[1] == "ARRAY" for row in rows):
            # The short name of an array's type: `_int4` for INT[].
            elements_of = dict(
                tuple(row)
                for row in self._rows(
                    connection,
                    "SELECT column_name, udt_name FROM information_schema.columns "
                    "WHERE table_schema = $1 AND table_name = $2 AND data_type = 'ARRAY'",
                    [self._schema(connection, schema), table_name],
                )
            )
        for name, data_type, nullable, default_sql, length, precision, scale in rows:
            autoincrement = default_sql is not None and str(default_sql).startswith("nextval(")
            if data_type == "ARRAY":
                element = _ARRAY_ELEMENTS.get(str(elements_of.get(name)), sqltypes.NullType)
                kind: Any = ARRAY(element())
            else:
                kind = _reflected_type(str(data_type), length, precision, scale)
            column = {
                "name": name,
                "type": kind,
                "nullable": str(nullable).upper() in ("YES", "TRUE", "T", "1"),
                "default": None if autoincrement else default_sql,
                "autoincrement": autoincrement,
            }
            if default_sql is not None and str(default_sql).startswith(_GENERATED):
                column["default"] = None
                # The server has stored generated columns only.
                column["computed"] = {
                    "sqltext": str(default_sql)[len(_GENERATED) :],
                    "persisted": True,
                }
            columns.append(column)
        return columns

    def _constraints(
        self, connection: Any, table_name: str, schema: Optional[str], kind: str
    ) -> Dict[str, List[str]]:
        """``{constraint name: [column, ...]}`` for the table's constraints of ``kind``."""
        # Two queries joined here: the information_schema views are read one at a time.
        schema_name = self._schema(connection, schema)
        names = [
            r[0]
            for r in self._rows(
                connection,
                "SELECT constraint_name FROM information_schema.table_constraints "
                "WHERE table_schema = $1 AND table_name = $2 AND constraint_type = $3 "
                "ORDER BY constraint_name",
                [schema_name, table_name, kind],
            )
        ]
        out: Dict[str, List[str]] = {name: [] for name in names}
        for name, column in self._rows(
            connection,
            "SELECT constraint_name, column_name FROM information_schema.key_column_usage "
            "WHERE table_schema = $1 AND table_name = $2 ORDER BY constraint_name, ordinal_position",
            [schema_name, table_name],
        ):
            if name in out:
                out[name].append(column)
        return out

    @reflection.cache
    def get_pk_constraint(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> Dict[str, Any]:
        pks = self._constraints(connection, table_name, schema, "PRIMARY KEY")
        for name, columns in pks.items():
            return {"constrained_columns": columns, "name": name}
        return {"constrained_columns": [], "name": None}

    @reflection.cache
    def get_unique_constraints(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> List[Dict[str, Any]]:
        uniques = self._constraints(connection, table_name, schema, "UNIQUE")
        return [{"name": name, "column_names": cols} for name, cols in uniques.items()]

    @reflection.cache
    def get_foreign_keys(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> List[Dict[str, Any]]:
        schema_name = self._schema(connection, schema)
        local = self._constraints(connection, table_name, schema, "FOREIGN KEY")
        if not local:
            return []
        rules = self._rows(
            connection,
            "SELECT constraint_name, unique_constraint_schema, unique_constraint_name, "
            "update_rule, delete_rule FROM information_schema.referential_constraints "
            "WHERE constraint_schema = $1",
            [schema_name],
        )
        keys = []
        for name, ref_schema, ref_constraint, on_update, on_delete in rules:
            if name not in local:
                continue
            referred = self._rows(
                connection,
                "SELECT table_name, column_name FROM information_schema.key_column_usage "
                "WHERE constraint_schema = $1 AND constraint_name = $2 ORDER BY ordinal_position",
                [ref_schema, ref_constraint],
            )
            options = {}
            if on_update and on_update.upper() not in ("NO ACTION", "NONE"):
                options["onupdate"] = on_update.upper()
            if on_delete and on_delete.upper() not in ("NO ACTION", "NONE"):
                options["ondelete"] = on_delete.upper()
            keys.append(
                {
                    "name": name,
                    "constrained_columns": local[name],
                    "referred_schema": None
                    if ref_schema == schema_name and schema is None
                    else ref_schema,
                    "referred_table": referred[0][0] if referred else None,
                    "referred_columns": [r[1] for r in referred],
                    "options": options,
                }
            )
        return keys

    @reflection.cache
    def get_indexes(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> List[Dict[str, Any]]:
        schema_name = self._schema(connection, schema)
        constraint_names = {
            r[0]
            for r in self._rows(
                connection,
                "SELECT constraint_name FROM information_schema.table_constraints "
                "WHERE table_schema = $1 AND table_name = $2",
                [schema_name, table_name],
            )
        }
        rows = self._rows(
            connection,
            "SELECT index_name, non_unique, column_name FROM information_schema.statistics "
            "WHERE table_schema = $1 AND table_name = $2 ORDER BY index_name, seq_in_index",
            [schema_name, table_name],
        )
        indexes: Dict[str, Dict[str, Any]] = {}
        for name, non_unique, column in rows:
            if name in constraint_names:
                continue
            entry = indexes.setdefault(
                name, {"name": name, "column_names": [], "unique": not bool(int(non_unique))}
            )
            entry["column_names"].append(column)
        return list(indexes.values())

    @reflection.cache
    def get_check_constraints(
        self, connection: Any, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> List[Dict[str, Any]]:
        schema_name = self._schema(connection, schema)
        names = {
            r[0]
            for r in self._rows(
                connection,
                "SELECT constraint_name FROM information_schema.table_constraints "
                "WHERE table_schema = $1 AND table_name = $2",
                [schema_name, table_name],
            )
        }
        rows = self._rows(
            connection,
            "SELECT constraint_name, check_clause FROM information_schema.check_constraints "
            "WHERE constraint_schema = $1 ORDER BY constraint_name",
            [schema_name],
        )
        return [{"name": name, "sqltext": clause} for name, clause in rows if name in names]


def _reflected_type(data_type: str, length: Any, precision: Any, scale: Any) -> Any:
    simple = {
        "integer": sqltypes.INTEGER,
        "bigint": sqltypes.BIGINT,
        "smallint": sqltypes.SMALLINT,
        "real": sqltypes.REAL,
        "double precision": sqltypes.DOUBLE_PRECISION,
        "boolean": sqltypes.BOOLEAN,
        "date": sqltypes.DATE,
        "text": sqltypes.TEXT,
        "bytea": sqltypes.LargeBinary,
        "uuid": sqltypes.UUID,
        "json": sqltypes.JSON,
        "jsonb": sqltypes.JSON,
        "interval": INTERVAL,
    }
    if data_type in simple:
        return simple[data_type]()
    if data_type == "character varying":
        return sqltypes.VARCHAR(int(length)) if length else sqltypes.VARCHAR()
    if data_type == "character":
        return sqltypes.CHAR(int(length)) if length else sqltypes.CHAR()
    if data_type == "numeric":
        if precision is None:
            return sqltypes.NUMERIC()
        return sqltypes.NUMERIC(int(precision), int(scale or 0))
    if data_type.startswith("timestamp"):
        return sqltypes.TIMESTAMP(timezone="with time zone" in data_type)
    if data_type.startswith("time"):
        return sqltypes.TIME(timezone="with time zone" in data_type)
    return sqltypes.NullType()


_ARRAY_ELEMENTS: Dict[str, Any] = {
    "_int2": sqltypes.SMALLINT,
    "_int4": sqltypes.INTEGER,
    "_int8": sqltypes.BIGINT,
    "_float4": sqltypes.REAL,
    "_float8": sqltypes.DOUBLE_PRECISION,
    "_numeric": sqltypes.NUMERIC,
    "_bool": sqltypes.BOOLEAN,
    "_text": sqltypes.TEXT,
    "_varchar": sqltypes.VARCHAR,
    "_bpchar": sqltypes.CHAR,
    "_bytea": sqltypes.LargeBinary,
    "_date": sqltypes.DATE,
    "_time": sqltypes.TIME,
    "_timestamp": sqltypes.TIMESTAMP,
    "_timestamptz": lambda: sqltypes.TIMESTAMP(timezone=True),
    "_interval": INTERVAL,
    "_uuid": sqltypes.UUID,
    "_json": sqltypes.JSON,
    "_jsonb": sqltypes.JSON,
}


# --- asyncio ---


class _AsyncAdaptCursor:
    """A blocking-looking cursor over :class:`nusadb.aio.AsyncCursor`, for SQLAlchemy's greenlet
    bridge."""

    def __init__(self, cursor: Any, await_: Any) -> None:
        self._cursor = cursor
        self.await_ = await_
        self.arraysize = 1
        self.lastrowid = None

    @property
    def description(self) -> Any:
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        return int(self._cursor.rowcount)

    def execute(self, operation: str, parameters: Any = None) -> None:
        self.await_(self._cursor.execute(operation, parameters))

    def executemany(self, operation: str, seq_of_parameters: Any) -> None:
        self.await_(self._cursor.executemany(operation, seq_of_parameters))

    # The rows are here already. Reading them waits for nothing, so the result of an awaited
    # `conn.execute(...)` can be read outside SQLAlchemy's greenlet.

    def fetchone(self) -> Any:
        return self._cursor._rows._next_row()

    def fetchmany(self, size: Optional[int] = None) -> Any:
        rows = itertools.islice(iter(self.fetchone, None), size or self.arraysize)
        return list(rows)

    def fetchall(self) -> Any:
        return list(iter(self.fetchone, None))

    def __iter__(self) -> Any:
        while True:
            row = self.fetchone()
            if row is None:
                return
            yield row

    def close(self) -> None:
        pass

    def setinputsizes(self, *args: Any) -> None:
        pass

    def setoutputsize(self, *args: Any) -> None:
        pass

    async def _async_soft_close(self) -> None:
        # SQLAlchemy 2.0.44 and newer call this once a result is complete. The rows are held by
        # the cursor here, and it has nothing open on the server.
        pass


class _AsyncAdaptServerCursor(_AsyncAdaptCursor):
    """The same over a named cursor, whose rows come from the server as they are read."""

    def fetchone(self) -> Any:
        return self.await_(self._cursor.fetchone())

    def fetchmany(self, size: Optional[int] = None) -> Any:
        return self.await_(self._cursor.fetchmany(size or self.arraysize))

    def fetchall(self) -> Any:
        return self.await_(self._cursor.fetchall())

    async def _async_soft_close(self) -> None:
        await self._cursor.close()

    def close(self) -> None:
        self.await_(self._cursor.close())


def _adapted_connection_class() -> Any:
    from sqlalchemy.connectors.asyncio import AdaptedConnection
    from sqlalchemy.util.concurrency import await_only

    class AsyncAdaptConnection(AdaptedConnection):
        """A blocking-looking connection over :class:`nusadb.aio.AsyncConnection`."""

        __slots__ = ()
        await_ = staticmethod(await_only)

        def __init__(self, connection: Any) -> None:
            self._connection = connection

        def __getattr__(self, name: str) -> Any:
            return getattr(self._connection, name)

        def cursor(self, *args: Any, **kw: Any) -> _AsyncAdaptCursor:
            if kw.get("name") is not None:
                return _AsyncAdaptServerCursor(self._connection.cursor(**kw), self.await_)
            return _AsyncAdaptCursor(self._connection.cursor(), self.await_)

        def tpc_begin(self, xid: Any) -> None:
            self.await_(self._connection.tpc_begin(xid))

        def tpc_prepare(self) -> None:
            self.await_(self._connection.tpc_prepare())

        def tpc_commit(self, *xid: Any) -> None:
            self.await_(self._connection.tpc_commit(*xid))

        def tpc_rollback(self, *xid: Any) -> None:
            self.await_(self._connection.tpc_rollback(*xid))

        def tpc_recover(self) -> Any:
            return self.await_(self._connection.tpc_recover())

        def commit(self) -> None:
            self.await_(self._connection.commit())

        def rollback(self) -> None:
            self.await_(self._connection.rollback())

        def close(self) -> None:
            self.await_(self._connection.close())

        def terminate(self) -> None:
            self._connection._fail()

        @property
        def autocommit(self) -> bool:
            return bool(self._connection.autocommit)

        @autocommit.setter
        def autocommit(self, value: bool) -> None:
            self._connection.autocommit = value

    return AsyncAdaptConnection


class _AsyncAdaptModule:
    """The :mod:`nusadb` module as SQLAlchemy sees it under ``nusadb+asyncio``: everything of the
    blocking driver except ``connect``, which opens an :mod:`nusadb.aio` connection."""

    def __init__(self) -> None:
        for name, value in nusadb.__dict__.items():
            if name != "connect":
                self.__dict__[name] = value
        self._connection_class = _adapted_connection_class()

    def connect(self, *args: Any, **kwargs: Any) -> Any:
        from sqlalchemy.util.concurrency import await_only

        import nusadb.aio

        return self._connection_class(await_only(nusadb.aio.connect(*args, **kwargs)))


class NusaDialect_asyncio(NusaDialect):  # noqa: N801 - SQLAlchemy's naming for driver variants
    """The ``nusadb+asyncio://`` dialect, on :mod:`nusadb.aio`."""

    driver = "asyncio"
    is_async = True
    supports_statement_cache = True

    @classmethod
    def import_dbapi(cls) -> Any:
        return _AsyncAdaptModule()

    @classmethod
    def get_pool_class(cls, url: Any) -> Any:
        return sa_pool.AsyncAdaptedQueuePool

    def get_driver_connection(self, connection: Any) -> Any:
        return connection._connection

    def do_terminate(self, dbapi_connection: Any) -> None:
        dbapi_connection.terminate()


dialect = NusaDialect

try:
    # Alembic finds a dialect's migration support once the class is defined.
    import nusadb.alembic  # noqa: E402,F401
except ImportError:  # Alembic is not installed
    pass
