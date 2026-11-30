"""Nomes de schema, tabela e coluna em SQL montado como texto (TRUNCATE, REFRESH, ANALYZE, SELECT...).

Nomes não podem ir como parâmetro de consulta (:valor), por isso entram no texto. Para não interpolar o nome cru,
use estas funções: elas citam o nome pelas regras do dialeto (Postgres, Oracle...), via identifier_preparer do
SQLAlchemy, e escapam aspas.

O preparer só põe aspas quando é preciso (palavra reservada, maiúsculas, espaço, caractere especial). Um nome
minúsculo e simples sai igual, então o SQL dos YAMLs atuais não muda. Nomes com maiúsculas passam a ser
case-sensitive, como no próprio banco quando citados.
"""
from typing import Optional


def _dialect(bind):
    """Aceita Engine, Connection ou o próprio Dialect."""
    return getattr(bind, "dialect", bind)


def quote_identifier(bind, name: str) -> str:
    """Um nome (tabela, coluna, view) citado para o dialeto de `bind`."""
    if not name:
        raise ValueError("Nome de identificador vazio")

    return _dialect(bind).identifier_preparer.quote(name)


def qualified_name(bind, schema: Optional[str], name: str) -> str:
    """`schema.nome` citado para o dialeto de `bind` (só `nome`, se schema for vazio)."""
    preparer = _dialect(bind).identifier_preparer
    quoted = quote_identifier(bind, name)

    return f"{preparer.quote_schema(schema)}.{quoted}" if schema else quoted


def split_qualified_name(value: str, default_schema: Optional[str] = None) -> tuple[Optional[str], str]:
    """Separa "schema.nome" em (schema, nome). Sem schema no texto, usa default_schema."""
    schema, _, name = value.rpartition(".")

    return (schema or default_schema), name
