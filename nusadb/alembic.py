"""Alembic migrations on NusaDB.

Importing :mod:`nusadb.sqlalchemy` registers this with Alembic when it is installed, so an
``env.py`` needs nothing but a ``nusadb://`` URL. DDL is transactional on the server: a migration
that fails leaves nothing behind.
"""

from __future__ import annotations

import re
from typing import Any, Optional, Set, Tuple

from alembic.ddl.impl import DefaultImpl
from sqlalchemy import text as sql_text
from sqlalchemy import types as sqltypes

from nusadb.sqlalchemy import _guessed_identity_sql

# A cast the server or the model may write after a default: 'x'::text.
_CAST = re.compile(r"::[\w ]+(?:\([\d, ]+\))?(?:\[\])*$")
_NUMBER = re.compile(r"[-+]?\d+(?:\.\d+)?")


def _plain_default(default: Optional[str]) -> Optional[str]:
    """A column default without what can differ between two spellings of the same one."""
    if default is None:
        return None
    text = default.strip()
    while text.startswith("(") and text.endswith(")") and "(" not in text[1:-1]:
        text = text[1:-1].strip()
    text = _CAST.sub("", text)
    if text.startswith("'") and text.endswith("'") and _NUMBER.fullmatch(text[1:-1]):
        text = text[1:-1]
    if text.startswith("'"):
        return text
    text = text.lower()
    return "now()" if text == "current_timestamp" else text


class NusaImpl(DefaultImpl):
    """How Alembic runs and compares migrations on NusaDB."""

    __dialect__ = "nusadb"
    transactional_ddl = True

    def create_table(self, table: Any, **kw: Any) -> None:
        super().create_table(table, **kw)
        if self.as_sql and self.connection is None:
            for statement in _guessed_identity_sql(table, self.dialect):
                self.static_output(statement + self.command_terminator)

    def alter_column(
        self,
        table_name: str,
        column_name: str,
        *args: Any,
        server_default: Any = False,
        type_: Any = None,
        existing_type: Any = None,
        **kw: Any,
    ) -> None:
        kind = sqltypes.to_instance(existing_type if existing_type is not None else type_)
        text = getattr(server_default, "arg", server_default)
        if (
            isinstance(text, str)
            and _NUMBER.fullmatch(text)
            and isinstance(kind, (sqltypes.Integer, sqltypes.Numeric))
        ):
            # ALTER TABLE takes a number as the default of a number column, not the text '3' that
            # CREATE TABLE does.
            server_default = sql_text(text)
        super().alter_column(
            table_name,
            column_name,
            *args,
            server_default=server_default,
            type_=type_,
            existing_type=existing_type,
            **kw,
        )

    def compare_type(self, inspector_column: Any, metadata_column: Any) -> bool:
        # `sqlalchemy.Interval` is a TIMESTAMP column.
        if isinstance(metadata_column.type, sqltypes.Interval) and isinstance(
            inspector_column.type, sqltypes.DateTime
        ):
            return False
        if isinstance(metadata_column.type, sqltypes.ARRAY) and isinstance(
            inspector_column.type, sqltypes.ARRAY
        ):
            # The server reports every integer array as INT[].
            declared, found = metadata_column.type.item_type, inspector_column.type.item_type
            if isinstance(declared, sqltypes.Integer) and isinstance(found, sqltypes.Integer):
                return False
        return super().compare_type(inspector_column, metadata_column)

    def compare_server_default(
        self,
        inspector_column: Any,
        metadata_column: Any,
        rendered_metadata_default: Optional[str],
        rendered_inspector_default: Optional[str],
    ) -> bool:
        declared = getattr(metadata_column.server_default, "arg", None)
        if isinstance(declared, str):
            # A plain string is the value itself; the server shows it as an SQL literal.
            rendered_metadata_default = "'%s'" % declared.replace("'", "''")
        return _plain_default(rendered_inspector_default) != _plain_default(
            rendered_metadata_default
        )

    def _compare_identity_default(
        self, metadata_identity: Any, inspector_identity: Any
    ) -> Tuple[Set[str], Set[str], bool]:
        # Reflection does not tell an identity column from another that draws from a sequence, and
        # a column's identity cannot be altered: there is nothing a migration could do.
        return set(), set(), False
