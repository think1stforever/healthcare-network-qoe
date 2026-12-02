from __future__ import annotations

import argparse
import importlib
import json
import os
import re
import stat
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path

SNOWFLAKE_ACCOUNT = os.environ.get("SNOWFLAKE_ACCOUNT", "orgname-accountname")
SNOWFLAKE_ROLE = os.environ.get("SNOWFLAKE_ROLE", "HEALTH_OPS_ENG_ROLE")
SNOWFLAKE_DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "HEALTH_OPS_DB")
SNOWFLAKE_SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA", "STG_OBSERVE")
SNOWFLAKE_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "HEALTH_OPS_WH_S")
STATEMENT_TIMEOUT_SECONDS = 900
CLEANUP_TIMEOUT_SECONDS = 5
MAX_SCRATCH_OBJECTS = 150
QOE_V2_STATEMENT_KINDS = frozenset(
    {
        "CONNECTION SETUP",
        "CONTEXT PREFLIGHT",
        "SCRATCH PREFLIGHT",
        "CREATE TABLE",
        "CREATE PROCEDURE",
        "INSERT",
        "MERGE",
        "DELETE",
        "CALL",
        "SELECT",
        "WITH",
        "EVIDENCE PROCEDURE CALL",
        "TABLE ROW COUNT",
        "OTHER",
    }
)
SCRIPT_NAME_PATTERN = re.compile(r"R__QOE_V2_([0-9]{2})_[A-Za-z0-9_]+\.sql\Z")
FIXTURE_NAME_PATTERN = re.compile(r"F__QOE_V2_[A-Za-z0-9_]+\.sql\Z")
FIXTURE_PATH_PREFIX = "db/tests/qoe_v2/fixtures/"
SUFFIX_PATTERN = re.compile(r"[a-z0-9]{1,12}\Z")
OBJECT_NAME_PATTERN = re.compile(r"QOE_V2_T_([a-z0-9]{1,12})_([A-Z0-9_]+)\Z")
TRACK1_TABLES = {
    "OBSERVE_RAW_LANDING",
    "OBSERVE_INGEST_RUN",
    "QOE_NORMALIZED_METRIC",
    "QOE_FEATURE_5M",
    "QOE_FEAT_SDWAN_EDGE_HEARTBEAT_5M",
    "QOE_FEAT_SDWAN_LINK_5M",
    "QOE_FEAT_SDWAN_PATH_5M",
    "QOE_FEAT_WIRELESS_SITE_5M",
    "QOE_FEAT_CONTROLUP_TEST_5M",
    "QOE_FEAT_COLLECTOR_GUARD_5M",
    "QOE_FEAT_SDWAN_EDGE_QUALITY_5M",
    "QOE_FEAT_SOURCE_LINEAGE",
    "QOE_FEAT_MATERIALIZATION",
    "QOE_COMPONENT_SCORE",
    "QOE_REFERENCE_SNAPSHOT",
    "QOE_ENTITY_SNAPSHOT",
    "QOE_SYNTHETIC_TEST",
}
TABLE_FUNCTIONS = {"FLATTEN", "GENERATOR", "SPLIT_TO_TABLE"}
SQL_CALL_KEYWORDS = {
    "WHEN",
    "THEN",
    "ELSE",
    "AND",
    "OR",
    "NOT",
    "IN",
    "EXISTS",
    "ON",
    "USING",
    "AS",
    "FROM",
    "JOIN",
    "WHERE",
    "SELECT",
    "VALUES",
    "OVER",
    "BETWEEN",
    "CASE",
    "LATERAL",
}
SQL_TYPES_AND_KEYWORDS = {
    "AND",
    "ARRAY",
    "AS",
    "BINARY",
    "BOOLEAN",
    "BY",
    "CASE",
    "CHECK",
    "CONSTRAINT",
    "DECIMAL",
    "DOUBLE",
    "EXISTS",
    "FLOAT",
    "GEOGRAPHY",
    "GROUP",
    "GEOMETRY",
    "IN",
    "INTEGER",
    "KEY",
    "MAP",
    "NUMBER",
    "NUMERIC",
    "OBJECT",
    "ONLY",
    "OR",
    "OVER",
    "PARTITION",
    "PRIMARY",
    "RECURSIVE",
    "SELECT",
    "TABLE",
    "TIME",
    "RETURN",
    "BEGIN",
    "END",
    "DECLARE",
    "LET",
    "EXTRACT",
    "CAST",
    "TIMESTAMP",
    "TIMESTAMP_LTZ",
    "TIMESTAMP_NTZ",
    "TIMESTAMP_TZ",
    "UNIQUE",
    "USING",
    "VALUES",
    "VARIANT",
    "VECTOR",
    "VARCHAR",
    "WITH",
    "WITHOUT",
}
SQL_FUNCTIONS = {
    "ABS",
    "ACOS",
    "ARRAY_AGG",
    "ARRAY_CONSTRUCT",
    "ARRAY_CONSTRUCT_COMPACT",
    "ARRAY_CONTAINS",
    "ARRAY_SIZE",
    "AS_ARRAY",
    "AS_BOOLEAN",
    "AS_DATE",
    "AS_DECIMAL",
    "AS_DOUBLE",
    "AS_INTEGER",
    "AS_OBJECT",
    "AS_TIMESTAMP_NTZ",
    "AS_VARCHAR",
    "ASCII",
    "ASIN",
    "ATAN",
    "ATAN2",
    "AVG",
    "BOOLAND_AGG",
    "BOOLOR_AGG",
    "CEIL",
    "CEILING",
    "CHAR",
    "CHR",
    "COALESCE",
    "CONCAT",
    "CONTAINS",
    "CONVERT_TIMEZONE",
    "CORR",
    "COS",
    "COSH",
    "COUNT",
    "COUNT_IF",
    "COVAR_POP",
    "COVAR_SAMP",
    "CUME_DIST",
    "CURRENT_DATE",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "DATEADD",
    "DATEDIFF",
    "DATE_PART",
    "DATE_TRUNC",
    "DAYNAME",
    "DECODE",
    "DENSE_RANK",
    "DIV0",
    "DIV0NULL",
    "ENDSWITH",
    "EQUAL_NULL",
    "EXP",
    "FIRST_VALUE",
    "FLATTEN",
    "FLOOR",
    "GET",
    "GET_IGNORE_CASE",
    "GET_PATH",
    "GREATEST",
    "GREATEST_IGNORE_NULLS",
    "HASH",
    "IFF",
    "IFNULL",
    "INITCAP",
    "IS_ARRAY",
    "IS_NULL_VALUE",
    "IS_OBJECT",
    "LAST_DAY",
    "LAST_VALUE",
    "LEFT",
    "LEAD",
    "LEAST",
    "LEAST_IGNORE_NULLS",
    "LENGTH",
    "LISTAGG",
    "LN",
    "LOG",
    "LOWER",
    "LPAD",
    "LTRIM",
    "LAG",
    "MAX",
    "MAX_BY",
    "MD5",
    "MEDIAN",
    "MIN",
    "MIN_BY",
    "MOD",
    "MONTHNAME",
    "NEXT_DAY",
    "NTH_VALUE",
    "NULLIF",
    "NULLIFZERO",
    "NTILE",
    "NVL",
    "NVL2",
    "OBJECT_AGG",
    "OBJECT_CONSTRUCT",
    "OBJECT_CONSTRUCT_KEEP_NULL",
    "OBJECT_DELETE",
    "OBJECT_INSERT",
    "OBJECT_KEYS",
    "PARSE_JSON",
    "PERCENT_RANK",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "PI",
    "POWER",
    "RADIANS",
    "RANK",
    "RATIO_TO_REPORT",
    "REGEXP_COUNT",
    "REGEXP_INSTR",
    "REGEXP_LIKE",
    "REGEXP_REPLACE",
    "REGEXP_SUBSTR",
    "REPLACE",
    "REPEAT",
    "REVERSE",
    "RIGHT",
    "ROUND",
    "ROW_NUMBER",
    "RPAD",
    "RTRIM",
    "SHA1",
    "SHA2",
    "SIGN",
    "SIN",
    "SINH",
    "SOUNDEX",
    "SPLIT",
    "SPLIT_PART",
    "SPLIT_TO_TABLE",
    "SQRT",
    "STARTSWITH",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "SUBSTR",
    "SUBSTRING",
    "SUM",
    "TAN",
    "TANH",
    "TIME_FROM_PARTS",
    "TIME_SLICE",
    "TIMESTAMP_FROM_PARTS",
    "TO_BINARY",
    "TO_CHAR",
    "TO_DATE",
    "TO_DECIMAL",
    "TO_DOUBLE",
    "TO_NUMBER",
    "TO_TIME",
    "TO_TIMESTAMP",
    "TO_TIMESTAMP_LTZ",
    "TO_TIMESTAMP_NTZ",
    "TO_TIMESTAMP_TZ",
    "TO_VARIANT",
    "TO_VARCHAR",
    "TRANSLATE",
    "TRIM",
    "TRUNC",
    "TRY_CAST",
    "TRY_PARSE_JSON",
    "TRY_TO_DATE",
    "TRY_TO_DECIMAL",
    "TRY_TO_DOUBLE",
    "TRY_TO_NUMBER",
    "TRY_TO_TIMESTAMP",
    "TRY_TO_TIMESTAMP_LTZ",
    "TRY_TO_TIMESTAMP_NTZ",
    "TRY_TO_TIMESTAMP_TZ",
    "TYPEOF",
    "UPPER",
    "UUID_STRING",
    "VARIANCE",
    "VAR_POP",
    "VAR_SAMP",
    "WIDTH_BUCKET",
    "ZEROIFNULL",
}
IDENTIFIER_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*\Z")


@dataclass(frozen=True)
class SqlObject:
    kind: str
    name: str
    signature: str = ""


def validate_suffix(value: str) -> str:
    if not isinstance(value, str) or not SUFFIX_PATTERN.fullmatch(value):
        raise ValueError("suffix must be 1-12 lowercase letters or digits")
    return value


def validate_source_sha(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{40}", value):
        raise ValueError("source ref must resolve to a full lowercase commit SHA")
    return value


def select_scripts(pattern: str, repository_root: Path) -> list[Path]:
    if not isinstance(pattern, str) or not pattern:
        raise ValueError("script glob is required")
    prefix = "db/migrations/"
    relative_pattern = pattern[len(prefix) :] if pattern.startswith(prefix) else pattern
    if (
        "/" in relative_pattern
        or "\\" in relative_pattern
        or ".." in relative_pattern
        or not relative_pattern.startswith("R__QOE_V2_")
        or not relative_pattern.endswith(".sql")
        or not re.fullmatch(r"[A-Za-z0-9_*?\[\]!-]+\.sql", relative_pattern)
    ):
        raise ValueError("script glob must select only db/migrations/R__QOE_V2_*.sql")
    migration_dir = (repository_root / "db" / "migrations").resolve()
    matches = [path.resolve() for path in migration_dir.glob(relative_pattern) if path.is_file()]
    if not matches:
        raise ValueError("script glob selected no QoE v2 repeatable migrations")
    if any(path.parent != migration_dir or not SCRIPT_NAME_PATTERN.fullmatch(path.name) for path in matches):
        raise ValueError("script glob selected an invalid migration")
    return sorted(matches, key=lambda path: (int(SCRIPT_NAME_PATTERN.fullmatch(path.name).group(1)), path.name))


def select_fixture_scripts(pattern: str, repository_root: Path) -> list[Path]:
    if pattern == "":
        return []
    if not isinstance(pattern, str) or not pattern.startswith(FIXTURE_PATH_PREFIX):
        raise ValueError("fixture glob must select only db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql")
    relative_pattern = pattern[len(FIXTURE_PATH_PREFIX) :]
    if (
        "/" in relative_pattern
        or "\\" in relative_pattern
        or ".." in relative_pattern
        or not relative_pattern.startswith("F__QOE_V2_")
        or not relative_pattern.endswith(".sql")
        or not re.fullmatch(r"[A-Za-z0-9_*?\[\]!-]+\.sql", relative_pattern)
    ):
        raise ValueError("fixture glob must select only db/tests/qoe_v2/fixtures/F__QOE_V2_*.sql")
    fixture_dir = (repository_root / "db" / "tests" / "qoe_v2" / "fixtures").resolve()
    matches = [path.resolve() for path in fixture_dir.glob(relative_pattern) if path.is_file()]
    if not matches:
        raise ValueError("fixture glob selected no QoE v2 fixtures")
    if any(path.parent != fixture_dir or not FIXTURE_NAME_PATTERN.fullmatch(path.name) for path in matches):
        raise ValueError("fixture glob selected an invalid fixture")
    return sorted(matches, key=lambda path: path.name)


def _dollar_delimiter(sql: str, index: int) -> str | None:
    return "$$" if sql.startswith("$$", index) else None


def _find_dollar_end(sql: str, start: int, delimiter: str) -> int:
    return sql.find(delimiter, start)


def split_sql_statements(sql: str) -> list[str]:
    statements = []
    start = 0
    index = 0
    quote = ""
    while index < len(sql):
        if quote:
            if sql[index] == quote:
                if index + 1 < len(sql) and sql[index + 1] == quote:
                    index += 2
                    continue
                quote = ""
            elif sql[index] == "\\" and quote == "'":
                index += 2
                continue
            index += 1
            continue
        if sql.startswith("--", index):
            newline = sql.find("\n", index + 2)
            index = len(sql) if newline < 0 else newline + 1
            continue
        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise ValueError("unterminated SQL block comment")
            index = end + 2
            continue
        if sql[index] in "'\"":
            quote = sql[index]
            index += 1
            continue
        delimiter = _dollar_delimiter(sql, index)
        if delimiter:
            end = _find_dollar_end(sql, index + len(delimiter), delimiter)
            if end < 0:
                raise ValueError("unterminated SQL dollar-quoted body")
            index = end + len(delimiter)
            continue
        if sql[index] == ";":
            statement = sql[start:index].strip()
            if statement:
                statements.append(statement)
            start = index + 1
        index += 1
    if quote:
        raise ValueError("unterminated SQL quoted value")
    tail = sql[start:].strip()
    if tail:
        statements.append(tail)
    return statements


def _rewrite_code(sql: str, suffix: str) -> str:
    pieces = []
    index = 0
    while index < len(sql):
        if sql.startswith("--", index):
            end = sql.find("\n", index + 2)
            end = len(sql) if end < 0 else end
            pieces.append(sql[index:end])
            index = end
            continue
        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise ValueError("unterminated SQL block comment")
            pieces.append(sql[index : end + 2])
            index = end + 2
            continue
        if sql[index] == "'":
            end = index + 1
            while end < len(sql):
                if sql[end] == "'":
                    if end + 1 < len(sql) and sql[end + 1] == "'":
                        end += 2
                        continue
                    end += 1
                    break
                if sql[end] == "\\":
                    end += 2
                else:
                    end += 1
            pieces.append(sql[index:end])
            index = end
            continue
        if sql[index] == '"':
            end = index + 1
            while end < len(sql):
                if sql[end] == '"':
                    if end + 1 < len(sql) and sql[end + 1] == '"':
                        end += 2
                        continue
                    end += 1
                    break
                end += 1
            quoted = sql[index:end]
            if "QOE_V2_" in quoted:
                quoted = re.sub(r"(?<![A-Za-z0-9_])QOE_V2_", f"QOE_V2_T_{suffix}_", quoted)
            pieces.append(quoted)
            index = end
            continue
        delimiter = _dollar_delimiter(sql, index)
        if delimiter:
            end = _find_dollar_end(sql, index + len(delimiter), delimiter)
            if end < 0:
                raise ValueError("unterminated SQL dollar-quoted body")
            body = sql[index + len(delimiter) : end]
            pieces.extend((delimiter, _rewrite_code(body, suffix), delimiter))
            index = end + len(delimiter)
            continue
        match = re.match(r"(?<![A-Za-z0-9_])QOE_V2_", sql[index:])
        if match:
            pieces.append(f"QOE_V2_T_{suffix}_")
            index += len("QOE_V2_")
            continue
        pieces.append(sql[index])
        index += 1
    return "".join(pieces)


def rewrite_qoe_v2_names(sql: str, suffix: str) -> str:
    validate_suffix(suffix)
    return _rewrite_code(sql, suffix)


def _mask_sql_lexemes(
    sql: str,
    *,
    mask_single_quoted_literals: bool = False,
    mask_double_quoted_identifiers: bool = False,
    mask_comments: bool = False,
    mask_dollar_quoted_bodies: bool = False,
    single_quoted_literals: list[str] | None = None,
) -> str:
    result = []
    index = 0

    def masked(value: str) -> str:
        return "".join(char if char in "\r\n" else " " for char in value)

    while index < len(sql):
        if sql.startswith(("--", "//"), index):
            end = sql.find("\n", index + 2)
            end = len(sql) if end < 0 else end
            value = sql[index:end]
            result.append(masked(value) if mask_comments else value)
            index = end
            continue
        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise ValueError("unterminated SQL block comment")
            if "/*" in sql[index + 2 : end]:
                raise ValueError("nested SQL block comments are not allowed")
            end += 2
            value = sql[index:end]
            result.append(masked(value) if mask_comments else value)
            index = end
            continue
        if sql[index] in "'\"":
            quote = sql[index]
            end = index + 1
            while end < len(sql):
                if sql[end] == quote:
                    if end + 1 < len(sql) and sql[end + 1] == quote:
                        end += 2
                        continue
                    end += 1
                    break
                if sql[end] == "\\" and quote == "'" and end + 1 < len(sql):
                    end += 2
                else:
                    end += 1
            value = sql[index:end]
            if quote == "'" and single_quoted_literals is not None:
                single_quoted_literals.append(value[1:-1])
            should_mask = mask_single_quoted_literals if quote == "'" else mask_double_quoted_identifiers
            result.append(masked(value) if should_mask else value)
            index = end
            continue
        delimiter = _dollar_delimiter(sql, index)
        if delimiter:
            end = _find_dollar_end(sql, index + len(delimiter), delimiter)
            if end < 0:
                raise ValueError("unterminated SQL dollar-quoted body")
            end += len(delimiter)
            value = sql[index + len(delimiter) : end - len(delimiter)]
            if mask_dollar_quoted_bodies:
                result.append(masked(sql[index:end]))
            else:
                result.extend(
                    (
                        delimiter,
                        _mask_sql_lexemes(
                            value,
                            mask_single_quoted_literals=mask_single_quoted_literals,
                            mask_double_quoted_identifiers=mask_double_quoted_identifiers,
                            mask_comments=mask_comments,
                            mask_dollar_quoted_bodies=mask_dollar_quoted_bodies,
                            single_quoted_literals=single_quoted_literals,
                        ),
                        delimiter,
                    )
                )
            index = end
            continue
        result.append(sql[index])
        index += 1
    return "".join(result)


def _mask_single_quoted_literals(sql: str) -> str:
    return _mask_sql_lexemes(sql, mask_single_quoted_literals=True)


def _mask_double_quoted_identifiers(sql: str) -> str:
    return _mask_sql_lexemes(sql, mask_double_quoted_identifiers=True)


def _remove_comments(sql: str) -> str:
    return _mask_sql_lexemes(sql, mask_comments=True).strip()


def _split_top_level(value: str) -> list[str]:
    parts = []
    start = 0
    depth = 0
    quote = ""
    index = 0
    while index < len(value):
        char = value[index]
        if quote:
            if char == "\\" and quote == "'" and index + 1 < len(value):
                index += 2
                continue
            if char == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 2
                    continue
                quote = ""
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                raise ValueError("invalid procedure signature")
        elif char == "," and depth == 0:
            parts.append(value[start:index].strip())
            start = index + 1
        index += 1
    if depth != 0 or quote:
        raise ValueError("invalid procedure signature")
    if value[start:].strip():
        parts.append(value[start:].strip())
    return parts


def _matching_parenthesis(value: str, start: int) -> int:
    depth = 0
    quote = ""
    index = start
    while index < len(value):
        char = value[index]
        if quote:
            if char == "\\" and quote == "'" and index + 1 < len(value):
                index += 2
                continue
            if char == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 2
                    continue
                quote = ""
        elif char in "'\"":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    raise ValueError("unclosed SQL parenthesis")


def _procedure_signature(parameters: str) -> str:
    types = []
    for parameter in _split_top_level(parameters):
        if not parameter:
            continue
        parameter = re.split(r"\s+DEFAULT\s+", parameter, maxsplit=1, flags=re.IGNORECASE)[0]
        match = re.fullmatch(
            r"(?:(?:IN|OUT|INOUT)\s+)?[A-Za-z_][A-Za-z0-9_]*\s+([A-Za-z_][A-Za-z0-9_]*(?:\s*\([^()]*\))?(?:\s+(?:WITH|WITHOUT)\s+TIME\s+ZONE)?)",
            parameter.strip(),
            flags=re.IGNORECASE,
        )
        if not match:
            raise ValueError("unsupported Snowflake procedure parameter signature")
        types.append(re.sub(r"\s+", " ", match.group(1)).upper().replace(" (", "("))
    return ", ".join(types)


def _canonical_name(reference: str) -> str:
    parts = reference.split(".")
    if len(parts) == 1:
        name = parts[0]
    elif len(parts) == 2 and parts[0].upper() == SNOWFLAKE_SCHEMA:
        name = parts[1]
    elif len(parts) == 3 and parts[0].upper() == SNOWFLAKE_DATABASE and parts[1].upper() == SNOWFLAKE_SCHEMA:
        name = parts[2]
    else:
        raise ValueError("Snowflake object must be in the approved DEV schema")
    if not IDENTIFIER_PATTERN.fullmatch(name):
        raise ValueError("quoted or invalid Snowflake identifiers are not allowed")
    return name


def _check_target(reference: str, suffix: str) -> str:
    name = _canonical_name(reference)
    match = OBJECT_NAME_PATTERN.fullmatch(name)
    if not match or match.group(1) != suffix:
        raise ValueError("writes must target this run's QOE_V2_T scratch namespace")
    return name


def _reject_track1_non_select_references(sql: str) -> None:
    code = _mask_sql_lexemes(
        sql, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
    )
    for table in TRACK1_TABLES:
        for match in re.finditer(rf"\b{table}\b", code, re.IGNORECASE):
            preceding_statement = code[: match.start()].rsplit(";", 1)[-1]
            if not re.search(r"\bSELECT\b", preceding_statement, re.IGNORECASE):
                raise ValueError("Track 1 tables may appear only in SELECT queries")


def _cte_scopes(sql: str) -> tuple[str, list[tuple[str, int, int, int]], list[int], set[int]]:
    code = _mask_sql_lexemes(
        sql, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
    )
    depths = []
    stack = []
    closing = {}
    for index, char in enumerate(code):
        if char == "(":
            depths.append(len(stack))
            stack.append(index)
        elif char == ")":
            depths.append(len(stack) - 1)
            if stack:
                closing[stack.pop()] = index
        else:
            depths.append(len(stack))
    scopes = []
    declarations = set()
    for match in re.finditer(r"\bWITH\s+(?P<recursive>RECURSIVE\s+)?", code, re.IGNORECASE):
        with_depth = depths[match.start()]
        recursive = match.group("recursive") is not None
        outer_opens = [opening for opening, close in closing.items() if opening < match.start() < close]
        scope_end = closing[max(outer_opens)] if outer_opens else len(code)
        if not outer_opens:
            semicolon = next(
                (i for i in range(match.end(), len(code)) if code[i] == ";" and depths[i] == with_depth),
                None,
            )
            if semicolon is not None:
                scope_end = semicolon
        index = match.end()
        names = []
        while True:
            name_start = index
            name = re.match(r"[A-Za-z_][A-Za-z0-9_$]*", code[index:])
            if not name:
                break
            cte_name = name.group(0).upper()
            index += name.end()
            index = _skip_sql_trivia(code, index)
            if index < len(code) and code[index] == "(":
                index = closing.get(index, index) + 1
                index = _skip_sql_trivia(code, index)
            as_match = re.match(r"AS\b", code[index:], re.IGNORECASE)
            if not as_match:
                break
            index += as_match.end()
            index = _skip_sql_trivia(code, index)
            if index >= len(code) or code[index] != "(":
                break
            body_open = index
            body_close = closing.get(body_open)
            if body_close is None:
                break
            names.append((cte_name, body_open + 1 if recursive else body_close + 1, name_start))
            index = body_close + 1
            index = _skip_sql_trivia(code, index)
            if index >= len(code) or code[index] != ",":
                break
            index += 1
            index = _skip_sql_trivia(code, index)
        for name, visible_from, name_start in names:
            scopes.append((name, visible_from, scope_end, with_depth))
            declarations.add(name_start)
    return code, scopes, depths, declarations


def _is_cte_source(name: str, position: int, scopes: list[tuple[str, int, int, int]], depth: int) -> bool:
    return any(
        cte_name == name and start <= position < end and depth >= scope_depth
        for cte_name, start, end, scope_depth in scopes
    )


def _skip_sql_trivia(sql: str, index: int) -> int:
    while index < len(sql):
        if sql[index].isspace():
            index += 1
        elif sql.startswith("--", index):
            newline = sql.find("\n", index + 2)
            index = len(sql) if newline < 0 else newline + 1
        elif sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise ValueError("unterminated SQL block comment")
            index = end + 2
        else:
            return index
    return index


def _procedure_body_parts(sql: str) -> tuple[str, str]:
    index = 0
    while index < len(sql):
        if sql.startswith("--", index):
            newline = sql.find("\n", index + 2)
            index = len(sql) if newline < 0 else newline + 1
            continue
        if sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise ValueError("unterminated SQL block comment")
            index = end + 2
            continue
        if sql[index] in "'\"":
            quote = sql[index]
            index += 1
            while index < len(sql):
                if sql[index] == "\\" and quote == "'":
                    index += 2
                elif sql[index] == quote:
                    if index + 1 < len(sql) and sql[index + 1] == quote:
                        index += 2
                    else:
                        index += 1
                        break
                else:
                    index += 1
            continue
        delimiter = _dollar_delimiter(sql, index)
        if delimiter:
            end = _find_dollar_end(sql, index + len(delimiter), delimiter)
            if end < 0:
                raise ValueError("unterminated SQL dollar-quoted declaration")
            index = end + len(delimiter)
            continue
        word = re.match(r"[A-Za-z_][A-Za-z0-9_$]*", sql[index:])
        if word:
            end = index + word.end()
            if word.group(0).upper() == "AS":
                delimiter_start = _skip_sql_trivia(sql, end)
                delimiter = _dollar_delimiter(sql, delimiter_start)
                if delimiter:
                    body_start = delimiter_start + len(delimiter)
                    body_end = _find_dollar_end(sql, body_start, delimiter)
                    if body_end < 0:
                        raise ValueError("unterminated SQL procedure body")
                    return sql[:index], sql[body_start:body_end]
            index = end
            continue
        index += 1
    raise ValueError("SQL procedure must use a dollar-quoted body")


def _source_sql(statement: str) -> str:
    sql = _remove_comments(statement)
    create = re.match(r"CREATE\s+OR\s+REPLACE\s+PROCEDURE\s+([A-Za-z_][A-Za-z0-9_$.]*)", sql, re.IGNORECASE)
    if not create:
        return sql
    tail = sql[create.end() :].lstrip()
    close = _matching_parenthesis(tail, 0)
    _, body = _procedure_body_parts(tail[close + 1 :])
    return body


def _validate_scalar_functions(statement: str) -> None:
    source_sql = _source_sql(statement)
    code = _mask_sql_lexemes(source_sql, mask_single_quoted_literals=True, mask_comments=True)
    _, _, _, cte_declarations = _cte_scopes(source_sql)
    if re.search(r"\b(?:NEXTVAL|CURRVAL)\b", code, re.IGNORECASE):
        raise ValueError("Snowflake sequence access is not allowed")
    if re.search(r"\"(?:\"\"|[^\"])+\"\s*\(", code):
        raise ValueError("quoted scalar functions are not allowed")
    create_table = re.match(
        r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+([A-Za-z_][A-Za-z0-9_$.]*)",
        code,
        re.IGNORECASE,
    )
    insert_target_starts = {
        match.start(1) + match.group(1).rfind(".") + 1
        for match in re.finditer(
            r"\bINSERT\s+(?:OVERWRITE\s+)?INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)\s*\(",
            code,
            re.IGNORECASE,
        )
    }
    create_target_start = (
        create_table.start(1) + create_table.group(1).rfind(".") + 1 if create_table else None
    )
    for match in re.finditer(r"(?<![A-Za-z0-9_$])([A-Za-z_][A-Za-z0-9_$]*)\s*\(", code):
        name = match.group(1).upper()
        preceding = code[: match.start()].rstrip()
        if (
            match.start(1) == create_target_start
            or match.start(1) in insert_target_starts
            or match.start(1) in cte_declarations
        ):
            continue
        if preceding.endswith("."):
            raise ValueError("qualified scalar functions are not allowed")
        if name in SQL_CALL_KEYWORDS:
            continue
        if name in TABLE_FUNCTIONS and re.search(r"\bTABLE\s*\(\s*$", preceding, re.IGNORECASE):
            continue
        if name == "IDENTIFIER" and re.search(r"\b(?:FROM|JOIN)\s*$", preceding, re.IGNORECASE):
            opening = code.find("(", match.end(1))
            if opening >= 0:
                closing = _matching_parenthesis(code, opening)
                if re.fullmatch(r"\s*:[A-Za-z_][A-Za-z0-9_$]*\s*", code[opening + 1 : closing]):
                    continue
        if re.search(r"\bFROM\s+VALUES\b.*\bAS\s*$", preceding, re.IGNORECASE | re.DOTALL):
            opening = code.find("(", match.end(1))
            if opening >= 0:
                closing = _matching_parenthesis(code, opening)
                if re.fullmatch(
                    r"\s*[A-Za-z_][A-Za-z0-9_$]*(?:\s*,\s*[A-Za-z_][A-Za-z0-9_$]*)*\s*",
                    code[opening + 1 : closing],
                ):
                    continue
        if name in {"IF", "WHILE", "FOR"} and re.search(
            r"\b(?:BEGIN|ELSE|THEN|DO)\s*$|;\s*$", preceding, re.IGNORECASE
        ):
            continue
        if re.search(r"\bCALL\s*$", preceding, re.IGNORECASE):
            continue
        if name in SQL_TYPES_AND_KEYWORDS:
            continue
        if name not in SQL_FUNCTIONS:
            raise ValueError("scalar function is not in the approved built-in allowlist")


def _top_level_sql_segments(code: str) -> list[str]:
    segments = []
    start = 0
    depth = 0
    for index, char in enumerate(code):
        if char == "(":
            depth += 1
        elif char == ")":
            depth = max(0, depth - 1)
        elif char == ";" and depth == 0:
            segments.append(code[start:index])
            start = index + 1
    segments.append(code[start:])
    return segments


def _reject_comma_sources(code: str) -> None:
    terminators = re.compile(
        r"\b(?:WHERE|GROUP|QUALIFY|HAVING|ORDER|LIMIT|UNION|INTERSECT|EXCEPT|MINUS)\b",
        re.IGNORECASE,
    )
    lexical_code = _mask_sql_lexemes(
        code, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
    )
    for statement_code in _top_level_sql_segments(lexical_code):
        for match in re.finditer(r"\bFROM\b", statement_code, re.IGNORECASE):
            index = match.end()
            while index < len(statement_code) and statement_code[index].isspace():
                index += 1
            values_source = re.match(r"VALUES\b", statement_code[index:], re.IGNORECASE)
            if values_source:
                index += values_source.end()
                while index < len(statement_code):
                    while index < len(statement_code) and statement_code[index].isspace():
                        index += 1
                    if index >= len(statement_code) or statement_code[index] != "(":
                        break
                    index = _matching_parenthesis(statement_code, index) + 1
                    while index < len(statement_code) and statement_code[index].isspace():
                        index += 1
                    if index < len(statement_code) and statement_code[index] == ",":
                        next_row = index + 1
                        while next_row < len(statement_code) and statement_code[next_row].isspace():
                            next_row += 1
                        if next_row < len(statement_code) and statement_code[next_row] == "(":
                            index = next_row
                            continue
                    break
            depth = 0
            while index < len(statement_code):
                if statement_code[index] == "(":
                    depth += 1
                elif statement_code[index] == ")":
                    if depth == 0:
                        break
                    depth -= 1
                elif statement_code[index] == "," and depth == 0:
                    raise ValueError("comma joins are not allowed; use explicit JOIN sources")
                elif depth == 0:
                    terminator = terminators.match(statement_code, index)
                    if terminator:
                        break
                index += 1


def _validate_parenthesized_sources(code: str) -> None:
    for match in re.finditer(r"\b(FROM|JOIN|USING)\b\s*(?:LATERAL\b\s*)?", code, re.IGNORECASE):
        keyword = match.group(1).upper()
        index = match.end()
        while index < len(code) and code[index].isspace():
            index += 1
        if index >= len(code) or code[index] != "(":
            continue
        close = _matching_parenthesis(code, index)
        inner = code[index + 1 : close].strip()
        if re.match(r"(?:SELECT|WITH|VALUES)\b", inner, re.IGNORECASE):
            continue
        if keyword == "USING" and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*(?:\s*,\s*[A-Za-z_][A-Za-z0-9_$]*)*", inner):
            continue
        if re.match(r"TABLE\s*\(\s*(?:FLATTEN|GENERATOR|SPLIT_TO_TABLE)\s*\(", inner, re.IGNORECASE):
            continue
        raise ValueError("parenthesized source must be a SELECT, VALUES, or approved table function")


def _is_input_binding_lookup(expression: str, suffix: str) -> bool:
    code = _mask_sql_lexemes(
        expression, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
    )
    source_name = f"QOE_V2_T_{suffix}_INPUT_BINDING"
    lookup = re.fullmatch(
        r"\s*SELECT\s+(?P<projection>(?:(?P<physical_alias>[A-Za-z_][A-Za-z0-9_$]*)\.)?PHYSICAL_TABLE"
        r"|MAX_BY\s*\(\s*(?:(?P<max_physical_alias>[A-Za-z_][A-Za-z0-9_$]*)\.)?PHYSICAL_TABLE\s*,"
        r"\s*(?:(?P<effective_alias>[A-Za-z_][A-Za-z0-9_$]*)\.)?EFFECTIVE_FROM_UTC\s*\)"
        r"|MIN\s*\(\s*(?:(?P<min_physical_alias>[A-Za-z_][A-Za-z0-9_$]*)\.)?PHYSICAL_TABLE\s*\))"
        r"\s+FROM\s+(?P<source>[A-Za-z_][A-Za-z0-9_$.]*)"
        r"(?:\s+(?:AS\s+)?(?P<alias>[A-Za-z_][A-Za-z0-9_$]*))?\s+WHERE\s+.+",
        code,
        re.IGNORECASE | re.DOTALL,
    )
    if not lookup:
        return False
    try:
        if _canonical_name(re.sub(r"\s+", "", lookup.group("source"))).upper() != source_name.upper():
            return False
    except ValueError:
        return False
    alias = lookup.group("alias")
    qualifiers = [
        lookup.group(name)
        for name in ("physical_alias", "max_physical_alias", "effective_alias", "min_physical_alias")
        if lookup.group(name)
    ]
    if qualifiers and (not alias or any(qualifier.upper() != alias.upper() for qualifier in qualifiers)):
        return False
    if re.search(r"\b(?:UNION|EXCEPT|INTERSECT|MINUS)\b", code, re.IGNORECASE):
        return False
    where = re.search(r"\bWHERE\b(?P<predicate>.*)$", expression, re.IGNORECASE | re.DOTALL)
    if not where:
        return False
    predicate = _mask_sql_lexemes(
        where.group("predicate"), mask_single_quoted_literals=True, mask_comments=True
    )
    effective_end = re.compile(
        r"\bEFFECTIVE_TO_UTC\s+IS\s+NULL\s+OR\s+:[A-Za-z_][A-Za-z0-9_$]*\s*<\s*EFFECTIVE_TO_UTC\b",
        re.IGNORECASE,
    )
    if re.search(r"\bOR\b", effective_end.sub(" ", predicate), re.IGNORECASE):
        return False
    if not re.search(r"\bBINDING_SET\s*=\s*:[A-Za-z_][A-Za-z0-9_$]*", predicate, re.IGNORECASE):
        return False
    return bool(re.search(r"\bLOGICAL_INPUT\s*=\s*'[^']+'", where.group("predicate"), re.IGNORECASE))


def _procedure_parameter_names(statement: str) -> set[str]:
    code = _remove_comments(statement)
    procedure = re.match(
        r"CREATE\s+OR\s+REPLACE\s+PROCEDURE\s+[A-Za-z_][A-Za-z0-9_$.]*",
        code,
        re.IGNORECASE,
    )
    if not procedure:
        return set()
    signature = code[procedure.end() :].lstrip()
    if not signature.startswith("("):
        return set()
    closing = _matching_parenthesis(signature, 0)
    names = set()
    for parameter in _split_top_level(signature[1:closing]):
        name = re.match(r'\s*(?:"((?:""|[^"])*)"|([A-Za-z_][A-Za-z0-9_$]*))', parameter)
        if name:
            names.add((name.group(1) or name.group(2)).replace('""', '"').upper())
    return names


def _input_binding_variable_assignments(
    sql: str, suffix: str, parameter_names: set[str] | None = None
) -> dict[str, list[bool]]:
    code = _remove_comments(sql)
    scan_code = _mask_sql_lexemes(code, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True)
    parameter_names = {name.upper() for name in parameter_names or set()}
    let_pattern = re.compile(
        r"\bLET\s+([A-Za-z_][A-Za-z0-9_$]*)"
        r"(?:\s+[A-Za-z_][A-Za-z0-9_$]*(?:\s*\([^()]*\))?)?\s*:=",
        re.IGNORECASE,
    )
    let_matches = list(let_pattern.finditer(scan_code))
    let_names = [match.group(1).upper() for match in let_matches]
    declared_names = []
    declaration_initializers = []
    for declaration in re.finditer(r"\bDECLARE\b(.*?)(?=\bBEGIN\b|\Z)", scan_code, re.IGNORECASE | re.DOTALL):
        if re.search(r"\bDECLARE\b", declaration.group(1), re.IGNORECASE):
            raise ValueError("shadowed procedure variable names are not allowed")
        offset = 0
        for entry in declaration.group(1).split(";"):
            variable = re.match(r"\s*([A-Za-z_][A-Za-z0-9_$]*)\s+(?!CURSOR\b)", entry, re.IGNORECASE)
            if variable:
                name = variable.group(1).upper()
                declared_names.append(name)
                initializer = re.search(r"\bDEFAULT\b|:=", entry[variable.end() :], re.IGNORECASE)
                if initializer:
                    expression_start = declaration.start(1) + offset + variable.end() + initializer.end()
                    declaration_initializers.append((name, expression_start))
            offset += len(entry) + 1
    local_names = declared_names + let_names
    if (
        len(set(declared_names)) != len(declared_names)
        or len(set(let_names)) != len(let_names)
        or set(declared_names).intersection(let_names)
        or set(local_names).intersection(parameter_names)
    ):
        raise ValueError("shadowed procedure variable names are not allowed")

    assignments: dict[str, list[bool]] = {}
    let_positions = {match.start(1) for match in let_matches}
    assignment_matches = [
        (match.group(1).upper(), match.end(), match.start(1)) for match in let_matches
    ]
    assignment_matches.extend(
        (name, expression_start, expression_start) for name, expression_start in declaration_initializers
    )
    for match in re.finditer(r"\b([A-Za-z_][A-Za-z0-9_$]*)\s*:=", scan_code):
        name = match.group(1).upper()
        if match.start(1) in let_positions or name not in local_names:
            continue
        assignment_matches.append((name, match.end(), match.start(1)))

    for name, end, _ in assignment_matches:
        index = end
        while index < len(scan_code) and scan_code[index].isspace():
            index += 1
        valid = False
        if index < len(scan_code) and scan_code[index] == "(":
            closing = _matching_parenthesis(scan_code, index)
            terminator = scan_code.find(";", closing + 1)
            if terminator >= 0 and not scan_code[closing + 1 : terminator].strip():
                valid = _is_input_binding_lookup(code[index + 1 : closing], suffix)
        assignments.setdefault(name, []).append(valid)
    return assignments


def _source_references(statement: str, suffix: str) -> set[str]:
    sql = _source_sql(statement)
    uncommented = _remove_comments(sql)
    if re.search(
        r"\b(?:FROM|JOIN|USING)\b\s*(?:LATERAL\b\s*)?'(?:''|[^'])*'",
        uncommented,
        re.IGNORECASE,
    ):
        raise ValueError("literal table sources are not allowed")
    if re.search(
        r"\b(?:FROM|JOIN|USING)\b\s*(?:LATERAL\b\s*)?(?:[A-Za-z_][A-Za-z0-9_$]*\s*\.\s*)*\"",
        uncommented,
        re.IGNORECASE,
    ):
        raise ValueError("quoted source identifiers are not allowed")
    code, cte_scopes, depths, _ = _cte_scopes(sql)
    binding_assignments = _input_binding_variable_assignments(sql, suffix, _procedure_parameter_names(statement))
    bound_input_variables = {
        name for name, valid_assignments in binding_assignments.items() if valid_assignments and all(valid_assignments)
    }
    _reject_comma_sources(code)
    _validate_parenthesized_sources(code)
    if re.search(r"\b(?:FROM|JOIN|USING)\b\s*(?:LATERAL\b\s*)?(?:[@$:]|'(?:''|[^'])*')", code, re.IGNORECASE):
        raise ValueError("stage and variable table sources are not allowed")
    references = set()
    pattern = re.compile(
        r"\b(?:FROM|JOIN|USING)\b\s*(?:(?:LATERAL|ONLY)\b\s*)?"
        r"([A-Za-z_][A-Za-z0-9_$]*(?:\s*\.\s*[A-Za-z_][A-Za-z0-9_$]*){0,2})",
        re.IGNORECASE,
    )
    for match in pattern.finditer(code):
        reference = re.sub(r"\s+", "", match.group(1))
        name = reference.split(".")[-1].upper()
        following = code[match.end() :].lstrip()
        if name == "LATERAL" and following.startswith("("):
            continue
        if name == "VALUES":
            continue
        if name == "TABLE" and following.startswith("("):
            function = re.match(r"\(\s*([A-Za-z_][A-Za-z0-9_$]*)\s*\(", following)
            if function and function.group(1).upper() in TABLE_FUNCTIONS:
                continue
            raise ValueError("table functions outside the approved set are not allowed")
        if name == "IDENTIFIER" and following.startswith("("):
            dynamic_source = re.match(r"\(\s*:([A-Za-z_][A-Za-z0-9_$]*)\s*\)", following)
            if dynamic_source and dynamic_source.group(1).upper() in bound_input_variables:
                continue
            raise ValueError("IDENTIFIER read variables must come from QOE_V2_INPUT_BINDING.PHYSICAL_TABLE")
        if following.startswith("("):
            if name in TABLE_FUNCTIONS:
                continue
            raise ValueError("dynamic table sources are not allowed")
        parts = reference.split(".")
        if len(parts) == 1 and _is_cte_source(name, match.start(1), cte_scopes, depths[match.start(1)]):
            continue
        canonical = _canonical_name(reference)
        canonical_upper = canonical.upper()
        if canonical_upper in TRACK1_TABLES:
            references.add(canonical)
            continue
        references.add(_check_target(canonical, suffix))
    return references


def _validate_source_ownership(references: set[str], selected_objects: dict[str, str]) -> None:
    for name in references:
        if name.upper() in TRACK1_TABLES:
            continue
        if selected_objects.get(name) != "table":
            raise ValueError("every source table must be an approved Track 1 input or selected scratch table")


def _mask_case_expressions(code: str) -> str:
    boundaries = {"BEGIN", "DO", "ELSE", "ELSEIF", "END", "EXCEPTION", "LOOP", "REPEAT", "THEN", "WHEN"}
    tokens = list(re.finditer(r"\b(?:CASE|END)\b", code, re.IGNORECASE))
    stack = []
    spans = []
    for token in tokens:
        if token.group(0).upper() == "CASE":
            if not stack:
                preceding = code[: token.start()].rstrip()
                previous = re.search(r"[A-Za-z_][A-Za-z0-9_$]*\Z", preceding)
                depth = 0
                for char in preceding:
                    if char == "(":
                        depth += 1
                    elif char == ")":
                        depth = max(0, depth - 1)
                starts_statement = (
                    not preceding
                    or preceding.endswith(";")
                    or (depth == 0 and previous and previous.group(0).upper() in boundaries)
                )
                if starts_statement:
                    continue
            stack.append(token.start())
        elif stack:
            start = stack.pop()
            if not stack:
                spans.append((start, token.end()))
    if stack or any(";" in code[start:end] for start, end in spans):
        return code
    masked = list(code)
    for start, end in spans:
        masked[start] = "X"
        for index in range(start + 1, end):
            masked[index] = " "
    return "".join(masked)


def _paren_depth_at(code: str, position: int) -> int:
    depth = 0
    for char in code[:position]:
        if char == "(":
            depth += 1
        elif char == ")":
            depth = max(0, depth - 1)
    return depth


def _is_scalar_function_call(code: str, keyword: re.Match[str]) -> bool:
    return re.match(r"\s*\(", code[keyword.end() :]) is not None


def _is_order_by_sort_direction(code: str, desc_match: re.Match[str]) -> bool:
    desc_depth = _paren_depth_at(code, desc_match.start())
    suffix = code[desc_match.end() :]
    if not re.match(r"\s*(?:[,);]|\Z|NULLS\b|LIMIT\b|OFFSET\b|FETCH\b|ROWS\b|RANGE\b)", suffix, re.IGNORECASE):
        return False
    clause_break = re.compile(
        r"\b(?:WHERE|GROUP\s+BY|HAVING|QUALIFY|LIMIT|OFFSET|FETCH|UNION|EXCEPT|INTERSECT|WINDOW)\b",
        re.IGNORECASE,
    )
    prefix = code[: desc_match.start()]
    for order_by in reversed(list(re.finditer(r"\bORDER\s+BY\b", prefix, re.IGNORECASE))):
        if _paren_depth_at(code, order_by.start()) != desc_depth:
            continue
        between = prefix[order_by.end() :]
        if ";" not in between and not clause_break.search(between):
            return True
    return False


def _validate_procedure_statement_heads(code: str) -> None:
    lexical_code = _mask_sql_lexemes(code, mask_double_quoted_identifiers=True)
    forbidden_pattern = re.compile(
        r"\b(?:ALTER|COMMENT|COPY|CREATE|DESC|DESCRIBE|DROP|EXECUTE|EXPLAIN|GRANT|LIST|PUT|"
        r"REMOVE|REVOKE|ROLLBACK|SET|SHOW|TRUNCATE|UNDROP|UNSET|UPDATE|USE)\b",
        re.IGNORECASE,
    )
    for forbidden in forbidden_pattern.finditer(lexical_code):
        if forbidden.group(0).upper() == "DESC" and _is_order_by_sort_direction(lexical_code, forbidden):
            continue
        if forbidden.group(0).upper() == "GET" and _is_scalar_function_call(lexical_code, forbidden):
            continue
        raise ValueError("procedure body contains a forbidden SQL operation")
    safe_code = _mask_case_expressions(lexical_code)
    allowed = {
        "BEGIN",
        "BREAK",
        "CALL",
        "CONTINUE",
        "DECLARE",
        "DELETE",
        "ELSE",
        "ELSEIF",
        "END",
        "EXCEPTION",
        "EXIT",
        "FOR",
        "IF",
        "INSERT",
        "LET",
        "LOOP",
        "MERGE",
        "NULL",
        "RAISE",
        "REPEAT",
        "RETURN",
        "SELECT",
        "THEN",
        "WHEN",
        "WHILE",
        "WITH",
    }
    boundaries = {"BEGIN", "DO", "ELSE", "ELSEIF", "END", "EXCEPTION", "LOOP", "REPEAT", "THEN", "WHEN"}
    declared_locals = set()
    declaration_entries = set()
    for declaration in re.finditer(r"\bDECLARE\b(.*?)(?=\bBEGIN\b|\Z)", safe_code, re.IGNORECASE | re.DOTALL):
        if re.search(r"\bDECLARE\b", declaration.group(1), re.IGNORECASE):
            raise ValueError("procedure body contains a forbidden SQL operation")
        offset = 0
        for entry in declaration.group(1).split(";"):
            variable = re.match(r"\s*([A-Za-z_][A-Za-z0-9_$]*)\s+(?!CURSOR\b)", entry, re.IGNORECASE)
            if variable:
                declaration_entries.add(declaration.start(1) + offset + variable.start(1))
                declared_locals.add(variable.group(1).upper())
            offset += len(entry) + 1
    declared_locals.update(
        match.group(1).upper()
        for match in re.finditer(
            r"\bLET\s+([A-Za-z_][A-Za-z0-9_$]*)\s+(?!CURSOR\b)", safe_code, re.IGNORECASE
        )
    )
    for match in re.finditer(r"[A-Za-z_][A-Za-z0-9_$]*", safe_code):
        preceding = safe_code[: match.start()].rstrip()
        previous = re.search(r"[A-Za-z_][A-Za-z0-9_$]*\Z", preceding)
        starts_statement = (
            not preceding
            or preceding.endswith(";")
            or (previous and previous.group(0).upper() in boundaries)
        )
        if match.start() in declaration_entries:
            continue
        if starts_statement and match.group(0).upper() == "OTHER" and re.search(
            r"\bEXCEPTION\b.*\bWHEN\s*$",
            preceding,
            re.IGNORECASE | re.DOTALL,
        ):
            continue
        variable_assignment = (
            match.group(0).upper() in declared_locals
            and re.match(r"\s*:=", safe_code[match.end() :]) is not None
        )
        if starts_statement and match.group(0).upper() not in allowed and not variable_assignment:
            raise ValueError("procedure body contains a forbidden SQL operation")


def _validate_procedure_body(body: str, suffix: str) -> set[tuple[str, str]]:
    safe_body = _mask_sql_lexemes(body, mask_double_quoted_identifiers=True, mask_comments=True)
    _reject_track1_non_select_references(safe_body)
    references = set()
    code = _mask_sql_lexemes(
        body, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
    )
    _validate_procedure_statement_heads(code)
    for pattern, keyword in (
        (r"\bINSERT\s+(?:OVERWRITE\s+)?INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)", "INSERT"),
        (r"\bMERGE\s+INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)", "MERGE"),
        (r"\bDELETE\s+FROM\s+([A-Za-z_][A-Za-z0-9_$.]*)", "DELETE"),
    ):
        targets = re.findall(pattern, code, flags=re.IGNORECASE)
        if len(re.findall(rf"\b{keyword}\b", code, flags=re.IGNORECASE)) != len(targets):
            raise ValueError("procedure body contains an unrecognized write")
        for target in targets:
            if target.split(".")[-1].upper() == f"QOE_V2_T_{suffix}_INPUT_BINDING".upper():
                raise ValueError("QOE_V2_INPUT_BINDING may only receive validated literal INSERT rows")
            references.add(("table", _check_target(target, suffix)))
    calls = re.findall(r"\bCALL\s+([A-Za-z_][A-Za-z0-9_$.]*)", code, flags=re.IGNORECASE)
    if len(re.findall(r"\bCALL\b", code, flags=re.IGNORECASE)) != len(calls):
        raise ValueError("procedure body contains an unrecognized procedure call")
    for target in calls:
        references.add(("procedure", _check_target(target, suffix)))
    if re.search(r"\bSELECT\b[^;]*\bINTO\b", code, flags=re.IGNORECASE):
        raise ValueError("SELECT INTO is not allowed in procedure bodies")
    return references


def _statement_references(statement: str, suffix: str) -> set[tuple[str, str]]:
    sql = _remove_comments(statement).strip().rstrip(";").strip()
    create = re.match(r"CREATE\s+OR\s+REPLACE\s+PROCEDURE\s+([A-Za-z_][A-Za-z0-9_$.]*)", sql, re.IGNORECASE)
    if create:
        tail = sql[create.end() :].lstrip()
        close = _matching_parenthesis(tail, 0)
        _, body = _procedure_body_parts(tail[close + 1 :])
        return _validate_procedure_body(body, suffix)
    for pattern in (
        r"INSERT\s+(?:OVERWRITE\s+)?INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)",
        r"MERGE\s+INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)",
        r"DELETE\s+FROM\s+([A-Za-z_][A-Za-z0-9_$.]*)",
    ):
        match = re.match(pattern, sql, re.IGNORECASE)
        if match:
            return {("table", _check_target(match.group(1), suffix))}
    call = re.fullmatch(r"CALL\s+([A-Za-z_][A-Za-z0-9_$.]*)\s*\(.*\)", sql, re.IGNORECASE | re.DOTALL)
    if call:
        return {("procedure", _check_target(call.group(1), suffix))}
    return set()


def _non_replacing_create(statement: str) -> str:
    uncommented = _remove_comments(statement)
    normalized = re.sub(r"^CREATE\s+OR\s+REPLACE\s+", "CREATE ", uncommented, count=1, flags=re.IGNORECASE)
    return re.sub(
        r"^CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+",
        "CREATE TABLE ",
        normalized,
        count=1,
        flags=re.IGNORECASE,
    )


def parse_and_guard_statement(statement: str, suffix: str) -> SqlObject | None:
    validate_suffix(suffix)
    sql = _remove_comments(statement).strip().rstrip(";").strip()
    if not sql:
        return None
    _validate_scalar_functions(sql)
    _source_references(sql, suffix)
    _reject_track1_non_select_references(sql)
    create = re.match(
        r"CREATE\s+(OR\s+REPLACE\s+)?(TABLE|PROCEDURE)\s+(IF\s+NOT\s+EXISTS\s+)?([A-Za-z_][A-Za-z0-9_$.]*)",
        sql,
        flags=re.IGNORECASE,
    )
    if create:
        kind = create.group(2).lower()
        if kind == "table" and bool(create.group(1)) == bool(create.group(3)):
            raise ValueError("tables must use CREATE TABLE IF NOT EXISTS or legacy CREATE OR REPLACE TABLE")
        if kind == "procedure" and (not create.group(1) or create.group(3)):
            raise ValueError("procedures must use CREATE OR REPLACE PROCEDURE")
        name = _check_target(create.group(4), suffix)
        if kind == "table":
            table_code = _mask_sql_lexemes(
                sql, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
            )
            if re.search(r"\b(?:CLONE|LIKE|REFERENCES)\b", table_code, re.IGNORECASE):
                raise ValueError("Track 1 tables cannot be cloned, copied, or referenced through DDL")
            return SqlObject("table", name)
        tail = sql[create.end() :].lstrip()
        if not tail.startswith("("):
            raise ValueError("procedure parameter signature is required")
        close = _matching_parenthesis(tail, 0)
        signature = _procedure_signature(tail[1:close])
        body_sql = tail[close + 1 :]
        header, body = _procedure_body_parts(body_sql)
        declaration = _mask_sql_lexemes(
            header, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
        )
        languages = re.findall(r"\bLANGUAGE\s+([A-Za-z_][A-Za-z0-9_]*)\b", declaration, re.IGNORECASE)
        if len(languages) != 1 or languages[0].upper() != "SQL":
            raise ValueError("only SQL stored procedures are allowed")
        if re.search(
            r"\b(?:EXTERNAL_ACCESS_INTEGRATIONS|SECRETS|PACKAGES|HANDLER|RUNTIME_VERSION)\b",
            declaration,
            re.IGNORECASE,
        ):
            raise ValueError("external or non-SQL procedure execution is not allowed")
        _validate_procedure_body(body, suffix)
        return SqlObject("procedure", name, signature)
    if re.match(r"SELECT\b", sql, flags=re.IGNORECASE):
        if re.search(
            r"\b(?:INTO|CALL|INSERT|MERGE|DELETE|UPDATE|CREATE|ALTER|DROP|TRUNCATE|COPY|EXECUTE)\b",
            sql,
            flags=re.IGNORECASE,
        ):
            raise ValueError("SELECT statement contains a forbidden operation")
        return None
    for pattern, keyword in (
        (r"INSERT\s+(?:OVERWRITE\s+)?INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)", "INSERT"),
        (r"MERGE\s+INTO\s+([A-Za-z_][A-Za-z0-9_$.]*)", "MERGE"),
        (r"DELETE\s+FROM\s+([A-Za-z_][A-Za-z0-9_$.]*)", "DELETE"),
    ):
        match = re.match(pattern, sql, flags=re.IGNORECASE)
        if match:
            if len(re.findall(rf"\b{keyword}\b", sql, flags=re.IGNORECASE)) != 1:
                raise ValueError("statement contains an unrecognized write")
            _check_target(match.group(1), suffix)
            _reject_track1_non_select_references(sql)
            if re.search(r"\b(?:CREATE|ALTER|DROP|TRUNCATE|COPY|EXECUTE)\b", sql, re.IGNORECASE):
                raise ValueError("DML statement contains a forbidden operation")
            return None
    call = re.fullmatch(r"CALL\s+([A-Za-z_][A-Za-z0-9_$.]*)\s*\(.*\)", sql, flags=re.IGNORECASE | re.DOTALL)
    if call:
        _check_target(call.group(1), suffix)
        return None
    raise ValueError("statement is not allowed by the QoE v2 SQL check")


def cleanup_statements(objects: list[SqlObject], suffix: str) -> list[str]:
    validate_suffix(suffix)
    validated = []
    seen = set()
    for obj in objects:
        if not isinstance(obj, SqlObject) or obj.kind not in {"table", "procedure"}:
            raise ValueError("cleanup state contains an invalid Snowflake object")
        name = _check_target(obj.name, suffix)
        signature = obj.signature if obj.kind == "procedure" else ""
        if obj.kind == "table" and obj.signature:
            raise ValueError("table cleanup state contains a procedure signature")
        if signature:
            parameter_types = _split_top_level(signature)
            type_pattern = re.compile(r"[A-Z][A-Z0-9_]*(?:\([A-Z0-9_, ]+\))?(?:\s+(?:WITH|WITHOUT)\s+TIME\s+ZONE)?\Z")
            if any(not type_pattern.fullmatch(parameter_type) for parameter_type in parameter_types):
                raise ValueError("cleanup procedure signature is invalid")
        key = (obj.kind, name, signature)
        if key in seen:
            continue
        seen.add(key)
        validated.append(SqlObject(obj.kind, name, signature))
    ordered = _ordered_objects(validated)
    statements = []
    for obj in ordered:
        if obj.kind != "procedure":
            continue
        statements.append(
            f"DROP PROCEDURE IF EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{obj.name}({obj.signature})"
        )
    for obj in ordered:
        if obj.kind == "table":
            statements.append(f"DROP TABLE IF EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{obj.name}")
    return statements


def _ordered_objects(objects: list[SqlObject]) -> list[SqlObject]:
    return [obj for obj in reversed(objects) if obj.kind == "procedure"] + [
        obj for obj in reversed(objects) if obj.kind == "table"
    ]


def _write_json(path: Path, value: dict, private: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = stat.S_IRUSR | stat.S_IWUSR if private else 0o644
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        if hasattr(os, "fchmod"):
            os.fchmod(descriptor, mode)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, indent=2, sort_keys=True, allow_nan=False)
            handle.write("\n")
        if not hasattr(os, "fchmod"):
            os.chmod(temporary_name, mode)
        os.replace(temporary_name, path)
    finally:
        if os.path.exists(temporary_name):
            os.unlink(temporary_name)


def _load_state(path: Path, suffix: str) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ValueError("cleanup state file is unavailable")
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or set(value) != {"version", "suffix", "objects"}:
        raise ValueError("cleanup state file is invalid")
    if value["version"] != 1 or value["suffix"] != suffix or not isinstance(value["objects"], list):
        raise ValueError("cleanup state file does not match this run")
    objects = []
    for item in value["objects"]:
        if not isinstance(item, dict) or set(item) != {"kind", "name", "signature", "status"}:
            raise ValueError("cleanup state object is invalid")
        if item["status"] not in {"pending", "created", "dropped"}:
            raise ValueError("cleanup state status is invalid")
        objects.append(SqlObject(item["kind"], item["name"], item["signature"]))
    cleanup_statements(objects, suffix)
    return value


def _execute(cursor, statement: str, parameters=None, timeout=STATEMENT_TIMEOUT_SECONDS):
    if parameters is None:
        return cursor.execute(statement, timeout=timeout)
    return cursor.execute(statement, parameters, timeout=timeout)


def _fetchone(cursor, statement: str, parameters=None):
    _execute(cursor, statement, parameters)
    return cursor.fetchone()


def _assert_context(cursor) -> None:
    row = _fetchone(cursor, "SELECT CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_WAREHOUSE()")
    expected = (SNOWFLAKE_ROLE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_WAREHOUSE)
    if not row or tuple(str(value or "").upper() for value in row) != expected:
        raise RuntimeError("Snowflake role or context did not match the approved DEV target")


def _assert_absent(cursor, obj: SqlObject) -> None:
    table = _fetchone(
        cursor,
        (
            f"SELECT TABLE_NAME FROM {SNOWFLAKE_DATABASE}.INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s LIMIT 1"
        ),
        (SNOWFLAKE_SCHEMA, obj.name.upper()),
    )
    procedure = _fetchone(
        cursor,
        (
            f"SELECT PROCEDURE_NAME FROM {SNOWFLAKE_DATABASE}.INFORMATION_SCHEMA.PROCEDURES "
            "WHERE PROCEDURE_SCHEMA = %s AND PROCEDURE_NAME = %s LIMIT 1"
        ),
        (SNOWFLAKE_SCHEMA, obj.name.upper()),
    )
    if table or procedure:
        raise RuntimeError("target scratch object already exists; choose a fresh suffix")


def _set_object_state(state_path: Path, state: dict, obj: SqlObject, status: str) -> None:
    entry = {"kind": obj.kind, "name": obj.name, "signature": obj.signature, "status": status}
    key = (obj.kind, obj.name, obj.signature)
    for existing in state["objects"]:
        if (existing["kind"], existing["name"], existing["signature"]) == key:
            existing["status"] = status
            _write_json(state_path, state, private=True)
            return
    state["objects"].append(entry)
    _write_json(state_path, state, private=True)


def _safe_procedure_return(value):
    statuses = {"SUCCESS", "SUCCEEDED", "OK", "PASS", "PASSED", "NOOP", "COMPLETED", "SKIPPED", "FAILED", "FAIL"}
    if value is None or type(value) is bool:
        return value
    if isinstance(value, str) and value.upper() in statuses:
        return value.upper()
    value_type = type(value).__name__
    if value_type not in {"dict", "list", "tuple", "bytes", "bytearray", "str", "int", "float", "Decimal"}:
        value_type = "other"
    return {"redacted": True, "value_type": value_type}


def _connection_from_environment():
    username = os.environ.get("SNOWFLAKE_DDL_USERNAME_NONPROD", "")
    private_key = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH", "")
    if not username or not private_key or not Path(private_key).is_file():
        raise RuntimeError("Snowflake non-production credentials are missing")
    connector = importlib.import_module("snowflake.connector")
    return connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=username,
        private_key_file=private_key,
        role=SNOWFLAKE_ROLE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
        warehouse=SNOWFLAKE_WAREHOUSE,
        application="qoe_v2_sql_check_ci",
        session_parameters={"STATEMENT_TIMEOUT_IN_SECONDS": STATEMENT_TIMEOUT_SECONDS},
    )


def _rewrite_physical_table_value(value: str, suffix: str, object_types: dict[str, str]) -> str:
    physical = re.fullmatch(r"'((?:''|[^'])*)'", value.strip(), re.DOTALL)
    if not physical:
        raise ValueError("QOE_V2_INPUT_BINDING PHYSICAL_TABLE values must be literal strings")
    physical_value = physical.group(1).replace("''", "'").strip()
    try:
        canonical = _canonical_name(physical_value)
    except ValueError as error:
        raise ValueError("QOE_V2_INPUT_BINDING PHYSICAL_TABLE is not an approved table name") from error
    canonical_upper = canonical.upper()
    if canonical_upper in TRACK1_TABLES:
        rewritten_value = physical_value.upper()
    elif canonical_upper.startswith("QOE_V2_"):
        if canonical_upper.startswith("QOE_V2_T_"):
            if not re.fullmatch(rf"QOE_V2_T_{re.escape(suffix.upper())}_[A-Z0-9_]+", canonical_upper):
                raise ValueError("QOE_V2_INPUT_BINDING PHYSICAL_TABLE must name this run's scratch object")
            scratch_name = canonical_upper
        else:
            scratch_name = f"QOE_V2_T_{suffix.upper()}_{canonical_upper[len('QOE_V2_'):]}"
        if object_types.get(scratch_name) != "table":
            raise ValueError("QOE_V2_INPUT_BINDING PHYSICAL_TABLE must name a selected scratch table")
        parts = physical_value.split(".")
        parts[-1] = scratch_name
        rewritten_value = ".".join(part.upper() for part in parts)
    else:
        raise ValueError("QOE_V2_INPUT_BINDING PHYSICAL_TABLE is not on the SELECT allowlist")
    return "'" + rewritten_value.replace("'", "''") + "'"


def _contains_top_level_set_operator(sql: str) -> bool:
    code = _mask_sql_lexemes(
        sql, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True, mask_comments=True
    )
    depth = 0
    for match in re.finditer(r"\(|\)|\b(?:UNION|EXCEPT|INTERSECT|MINUS)\b", code, re.IGNORECASE):
        token = match.group(0).upper()
        if token == "(":
            depth += 1
        elif token == ")":
            depth = max(depth - 1, 0)
        elif depth == 0:
            return True
    return False


def _binding_column_names(columns: list[str]) -> list[str]:
    names = []
    for column in columns:
        name = column.strip()
        if '"' in name:
            raise ValueError("quoted QOE_V2_INPUT_BINDING column identifiers are not allowed")
        if not IDENTIFIER_PATTERN.fullmatch(name):
            raise ValueError("QOE_V2_INPUT_BINDING column names must be simple identifiers")
        names.append(name.upper())
    return names


def _parse_values_relation(source: str) -> tuple[list[str], str, list[str], str]:
    index = len(source) - len(source.lstrip())
    rows = []
    while index < len(source) and source[index] == "(":
        closing = _matching_parenthesis(source, index)
        rows.append(source[index : closing + 1])
        index = closing + 1
        while index < len(source) and source[index].isspace():
            index += 1
        if index < len(source) and source[index] == ",":
            index += 1
            while index < len(source) and source[index].isspace():
                index += 1
        else:
            break
    alias = re.match(r"AS\s+([A-Za-z_][A-Za-z0-9_$]*)\s*\(([^()]*)\)", source[index:], re.IGNORECASE)
    if not rows or not alias:
        raise ValueError("QOE_V2_INPUT_BINDING writes require a literal VALUES source")
    tail = source[index + alias.end() :]
    if tail.strip() and not re.match(r"\s*WHERE\b", tail, re.IGNORECASE):
        raise ValueError("QOE_V2_INPUT_BINDING VALUES source has an unsupported tail")
    if _contains_top_level_set_operator(tail):
        raise ValueError("QOE_V2_INPUT_BINDING VALUES source cannot add an outer set-operation branch")
    columns = _binding_column_names(_split_top_level(alias.group(2)))
    return rows, alias.group(1), columns, source[index:]


def _rewrite_binding_values(
    rows: list[str], physical_index: int, source_column_count: int, suffix: str, object_types: dict[str, str]
) -> list[str]:
    rewritten_rows = []
    for row in rows:
        values = _split_top_level(row[1:-1])
        if len(values) != source_column_count:
            raise ValueError("QOE_V2_INPUT_BINDING VALUES rows must match their column list")
        values[physical_index] = _rewrite_physical_table_value(values[physical_index], suffix, object_types)
        rewritten_rows.append("(" + ", ".join(values) + ")")
    return rewritten_rows


def _rewrite_input_binding_physical_tables(statement: str, suffix: str, created_objects: dict[str, str]) -> str:
    clean_statement = _remove_comments(statement).strip()
    target_match = re.match(
        r"\s*(?P<operation>INSERT\s+(?:OVERWRITE\s+)?INTO|MERGE\s+INTO|DELETE\s+FROM|UPDATE)\s+"
        r"(?P<target>[A-Za-z_][A-Za-z0-9_$.]*)",
        clean_statement,
        re.IGNORECASE,
    )
    if not target_match:
        return statement
    target_name = _canonical_name(re.sub(r"\s+", "", target_match.group("target")))
    expected_binding = f"QOE_V2_T_{suffix}_INPUT_BINDING"
    if target_name.upper() != expected_binding.upper():
        return statement
    if not target_match.group("operation").upper().startswith("INSERT"):
        raise ValueError("QOE_V2_INPUT_BINDING may only receive validated literal INSERT rows")
    object_types = {name.upper(): kind for name, kind in created_objects.items()}
    direct_insert = re.fullmatch(
        r"(?is)(?P<prefix>\s*INSERT\s+(?:OVERWRITE\s+)?INTO\s+[A-Za-z_][A-Za-z0-9_$.]*\s*"
        r"\((?P<columns>[^()]*)\)\s+VALUES\s+)(?P<rows>.+?)\s*",
        clean_statement,
    )
    if direct_insert:
        columns = _binding_column_names(_split_top_level(direct_insert.group("columns")))
        if columns.count("PHYSICAL_TABLE") != 1:
            raise ValueError("QOE_V2_INPUT_BINDING writes require one PHYSICAL_TABLE column")
        rows = _split_top_level(direct_insert.group("rows"))
        invalid_rows = [
            row.strip()
            for row in rows
            if not row.strip().startswith("(")
            or _matching_parenthesis(row.strip(), 0) != len(row.strip()) - 1
        ]
        if invalid_rows:
            raise ValueError("QOE_V2_INPUT_BINDING writes require literal VALUES rows")
        rewritten_rows = _rewrite_binding_values(
            [row.strip() for row in rows], columns.index("PHYSICAL_TABLE"), len(columns), suffix, object_types
        )
        return direct_insert.group("prefix") + ", ".join(rewritten_rows)
    select_insert = re.fullmatch(
        r"(?is)\s*INSERT\s+(?:OVERWRITE\s+)?INTO\s+[A-Za-z_][A-Za-z0-9_$.]*\s*"
        r"\((?P<columns>[^()]*)\)\s+SELECT\s+(?P<select>.+?)\s+FROM\s+VALUES\s+(?P<source>.+)",
        clean_statement,
    )
    if not select_insert:
        raise ValueError("QOE_V2_INPUT_BINDING writes require explicit columns and literal VALUES rows")
    columns = _binding_column_names(_split_top_level(select_insert.group("columns")))
    if columns.count("PHYSICAL_TABLE") != 1:
        raise ValueError("QOE_V2_INPUT_BINDING writes require one PHYSICAL_TABLE column")
    rows, source_alias, source_columns, tail = _parse_values_relation(select_insert.group("source"))
    if source_columns.count("PHYSICAL_TABLE") != 1:
        raise ValueError("QOE_V2_INPUT_BINDING VALUES source must include one PHYSICAL_TABLE column")
    select_expressions = _split_top_level(select_insert.group("select"))
    if len(select_expressions) != len(columns):
        raise ValueError("QOE_V2_INPUT_BINDING SELECT must match its explicit target columns")
    physical_index = columns.index("PHYSICAL_TABLE")
    source_projection = re.fullmatch(
        rf"{re.escape(source_alias)}\.([A-Za-z_][A-Za-z0-9_$]*)",
        select_expressions[physical_index].strip(),
        re.IGNORECASE,
    )
    if not source_projection or source_projection.group(1).upper() != "PHYSICAL_TABLE":
        raise ValueError("QOE_V2_INPUT_BINDING PHYSICAL_TABLE must project directly from literal VALUES")
    if not set(source_columns).issubset(columns):
        raise ValueError("QOE_V2_INPUT_BINDING SELECT cannot drop literal source columns")
    rewritten_rows = []
    physical_source_index = source_columns.index("PHYSICAL_TABLE")
    for row in rows:
        values = _split_top_level(row[1:-1])
        if len(values) != len(source_columns):
            raise ValueError("QOE_V2_INPUT_BINDING VALUES rows must match their column list")
        physical_value = _rewrite_physical_table_value(
            values[physical_source_index], suffix, object_types
        )
        values[physical_source_index] = physical_value
        rewritten_rows.append("(" + ", ".join(values) + ")")
    source_text = select_insert.group("source")
    leading = source_text[: len(source_text) - len(source_text.lstrip())]
    rewritten_source = leading + ", ".join(rewritten_rows) + tail
    return clean_statement[: select_insert.start("source")] + rewritten_source

def _reject_input_binding_ctas(statement: str, suffix: str) -> None:
    code = _remove_comments(statement).strip()
    create = re.match(
        r"CREATE\s+(?:OR\s+REPLACE\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+"
        r"([A-Za-z_][A-Za-z0-9_$.]*)",
        code,
        re.IGNORECASE,
    )
    if not create:
        return
    target = _canonical_name(re.sub(r"\s+", "", create.group(1)))
    expected = f"QOE_V2_T_{suffix}_INPUT_BINDING"
    safe_code = _mask_sql_lexemes(code, mask_single_quoted_literals=True, mask_double_quoted_identifiers=True)
    if target.upper() == expected.upper() and re.search(r"\bAS\b", safe_code[create.end() :], re.IGNORECASE):
        raise ValueError("QOE_V2_INPUT_BINDING cannot be populated by CREATE AS")


def _prepare_scripts(pattern: str, root: Path, suffix: str, fixtures: str = ""):
    migration_files = select_scripts(pattern, root)
    fixture_files = select_fixture_scripts(fixtures, root)
    files = [(path, False) for path in migration_files] + [(path, True) for path in fixture_files]
    prepared = []
    all_objects = {}
    created_objects = {}
    all_references = set()
    all_source_references = set()
    fixture_object_pattern = re.compile(rf"QOE_V2_T_{re.escape(suffix)}_(FX_[A-Z0-9_]+|TEST_[A-Z0-9_]+)\Z")
    for path, is_fixture in files:
        source = path.read_text(encoding="utf-8")
        statements = split_sql_statements(source)
        if not statements:
            raise ValueError("selected SQL file has no statements")
        rewritten = []
        for statement in statements:
            target_sql = rewrite_qoe_v2_names(statement, suffix)
            _reject_input_binding_ctas(target_sql, suffix)
            target_sql = _rewrite_input_binding_physical_tables(target_sql, suffix, created_objects)
            obj = parse_and_guard_statement(target_sql, suffix)
            references = _statement_references(target_sql, suffix)
            source_references = _source_references(target_sql, suffix)
            dependencies = set(references)
            dependencies.update(
                ("table", name) for name in source_references if name.upper() not in TRACK1_TABLES
            )
            for kind, name in dependencies:
                if created_objects.get(name) != kind:
                    raise ValueError("every scratch dependency must be created by the selected scripts before use")
            if obj:
                if obj.name in all_objects:
                    raise ValueError("scratch object is defined more than once in the selected scripts")
                if is_fixture:
                    fixture_name = fixture_object_pattern.fullmatch(obj.name)
                    if not fixture_name:
                        raise ValueError("fixture objects must use QOE_V2_FX_ or QOE_V2_TEST_ names")
                    if (fixture_name.group(1).startswith("FX_") and obj.kind != "table") or (
                        fixture_name.group(1).startswith("TEST_") and obj.kind != "procedure"
                    ):
                        raise ValueError("fixture table and procedure names must match their object types")
                all_objects[obj.name] = obj.kind
                created_objects[obj.name] = obj.kind
            all_references.update(references)
            all_source_references.update(source_references)
            executable_sql = _non_replacing_create(target_sql) if obj else target_sql
            rewritten.append((executable_sql, obj, references, source_references))
        prepared.append((path, rewritten))
    for kind, name in all_references:
        if all_objects.get(name) != kind:
            raise ValueError("every scratch write or call target must be created by the selected scripts")
    if len(all_objects) > MAX_SCRATCH_OBJECTS:
        raise ValueError("selected scripts exceed the bounded cleanup object limit")
    _validate_source_ownership(all_source_references, all_objects)
    return prepared

def _redacted_script_name(path: Path) -> str:
    if not SCRIPT_NAME_PATTERN.fullmatch(path.name):
        raise ValueError("selected migration name is invalid")
    return path.name


def _redacted_fixture_name(path: Path) -> str:
    if not FIXTURE_NAME_PATTERN.fullmatch(path.name):
        raise ValueError("selected fixture name is invalid")
    return path.name


def _statement_kind(statement: str) -> str:
    code = _remove_comments(statement).lstrip()
    create = re.match(r"CREATE\s+(?:OR\s+REPLACE\s+)?(TABLE|PROCEDURE)\b", code, re.IGNORECASE)
    if create:
        return f"CREATE {create.group(1).upper()}"
    operation = re.match(r"([A-Za-z_]+)\b", code)
    if not operation:
        return "OTHER"
    kind = operation.group(1).upper()
    return kind if kind in {"INSERT", "MERGE", "DELETE", "CALL", "SELECT", "WITH"} else "OTHER"


def _snowflake_error_metadata(error: Exception, statement_index: int, statement_kind: str) -> dict | None:
    if not type(error).__module__.startswith("snowflake.connector"):
        return None
    errno = getattr(error, "errno", None)
    if type(errno) is not int or errno < 0:
        errno = None
    sqlstate = getattr(error, "sqlstate", None)
    if isinstance(sqlstate, str):
        sqlstate = sqlstate.upper()
        if not re.fullmatch(r"[A-Z0-9]{5}", sqlstate):
            sqlstate = None
    else:
        sqlstate = None
    return {
        "error_errno": errno,
        "error_sqlstate": sqlstate,
        "failed_statement_index": statement_index,
        "failed_statement_kind": statement_kind,
    }


def _fixture_diagnostic_codes(fixtures: list[Path]) -> set[str]:
    codes = set()
    for path in fixtures:
        literals = []
        _mask_sql_lexemes(
            path.read_text(encoding="utf-8"),
            mask_comments=True,
            mask_dollar_quoted_bodies=True,
            single_quoted_literals=literals,
        )
        codes.update(
            literal.replace("''", "'")
            for literal in literals
            if re.fullmatch(r"[A-Z0-9_]{1,40}", literal.replace("''", "'"))
        )
    return codes


def run_check(
    pattern: str,
    suffix: str,
    evidence_procedure: str | None,
    summary_path: Path,
    state_path: Path,
    repository_root: Path,
    source_sha: str,
    fixtures: str = "",
) -> int:
    started = time.monotonic()
    summary = {
        "workflow": "qoe_v2_sql_check",
        "status": "failed",
        "suffix": suffix,
        "source_sha": source_sha,
        "scripts": [],
        "fixtures": [],
        "objects_created": [],
        "table_row_counts": [],
        "evidence_procedure": None,
        "procedure_return_value": None,
        "durations_seconds": {"scripts": 0.0, "procedure": 0.0, "row_counts": 0.0, "total": 0.0},
        "error_class": None,
        "error_errno": None,
        "error_sqlstate": None,
        "failed_statement_index": None,
        "failed_statement_kind": None,
        "close_error": False,
    }
    connection = None
    statement_counter = 0
    current_statement_index = 0
    current_statement_kind = "CONNECTION SETUP"
    snowflake_error = False
    evidence_status_error = None
    failed_check_codes = []
    state = {"version": 1, "suffix": suffix, "objects": []}
    try:
        validate_suffix(suffix)
        validate_source_sha(source_sha)
        if state_path.exists() or state_path.is_symlink():
            raise ValueError("cleanup state path already exists")
        prepared = _prepare_scripts(pattern, repository_root, suffix, fixtures)
        selected_objects = [
            obj for _, statements in prepared for _, obj, _, _ in statements if obj is not None
        ]
        summary["scripts"] = [_redacted_script_name(path) for path in select_scripts(pattern, repository_root)]
        selected_fixtures = select_fixture_scripts(fixtures, repository_root)
        summary["fixtures"] = [_redacted_fixture_name(path) for path in selected_fixtures]
        fixture_diagnostic_codes = _fixture_diagnostic_codes(selected_fixtures)
        target_procedure = None
        if evidence_procedure:
            if not re.fullmatch(r"QOE_V2_[A-Za-z0-9_]+", evidence_procedure):
                raise ValueError("evidence procedure must be a QOE_V2_ procedure name")
            rewritten_name = rewrite_qoe_v2_names(evidence_procedure, suffix)
            target_procedure = next(
                (
                    obj
                    for _, statements in prepared
                    for _, obj, _, _ in statements
                    if obj and obj.kind == "procedure" and obj.name == rewritten_name
                ),
                None,
            )
            if not target_procedure or target_procedure.signature:
                raise ValueError("evidence procedure must be a selected zero-argument procedure")
        current_statement_kind = "CONNECTION SETUP"
        connection = _connection_from_environment()
        cursor = connection.cursor()
        current_statement_kind = "CONTEXT PREFLIGHT"
        _assert_context(cursor)
        _write_json(state_path, state, private=True)
        for obj in selected_objects:
            current_statement_index = 0
            current_statement_kind = "SCRATCH PREFLIGHT"
            _assert_absent(cursor, obj)
        created_keys = set()
        script_started = time.monotonic()
        for script_path, statements in prepared:
            for statement, obj, references, source_references in statements:
                statement_counter += 1
                selected_statement_index = statement_counter
                selected_statement_kind = _statement_kind(statement)
                dependencies = set(references)
                dependencies.update(
                    ("table", name) for name in source_references if name.upper() not in TRACK1_TABLES
                )
                if any((kind, name) not in created_keys for kind, name in dependencies):
                    raise RuntimeError("scratch dependencies have not been created by this run")
                if obj:
                    key = (obj.kind, obj.name)
                    _set_object_state(state_path, state, obj, "pending")
                    current_statement_index = selected_statement_index
                    current_statement_kind = selected_statement_kind
                    _execute(cursor, statement)
                    _set_object_state(state_path, state, obj, "created")
                    created_keys.add(key)
                    item = {"kind": obj.kind, "name": obj.name, "signature": obj.signature}
                    if item not in summary["objects_created"]:
                        summary["objects_created"].append(item)
                else:
                    current_statement_index = selected_statement_index
                    current_statement_kind = selected_statement_kind
                    _execute(cursor, statement)
        summary["durations_seconds"]["scripts"] = time.monotonic() - script_started
        if target_procedure:
            procedure_started = time.monotonic()
            summary["evidence_procedure"] = target_procedure.name
            statement_counter += 1
            current_statement_index = statement_counter
            current_statement_kind = "EVIDENCE PROCEDURE CALL"
            _execute(cursor, f"CALL {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{target_procedure.name}()")
            row = cursor.fetchone()
            return_value = row[0] if row else None
            summary["procedure_return_value"] = _safe_procedure_return(return_value)
            try:
                result_object = (
                    json.loads(return_value)
                    if isinstance(return_value, str)
                    else return_value
                )
            except (TypeError, ValueError):
                result_object = None
            status_value = result_object.get("status") if isinstance(result_object, dict) else None
            failed_check_codes = []
            if isinstance(result_object, dict) and "failed_checks" in result_object:
                checks = result_object["failed_checks"]
                if isinstance(checks, list):
                    failed_check_codes = [
                        code
                        if isinstance(code, str)
                        and re.fullmatch(r"[A-Z0-9_]{1,40}", code)
                        and code in fixture_diagnostic_codes
                        else "INVALID_CODE"
                        for code in checks[:20]
                    ]
                else:
                    failed_check_codes = ["INVALID_CODE"]
            if status_value != "PASS":
                if not isinstance(result_object, dict):
                    evidence_status_error = "non-object"
                elif "status" not in result_object:
                    evidence_status_error = "missing"
                elif isinstance(status_value, str) and status_value in {
                    "FAIL",
                    "FAILED",
                    "ERROR",
                    "BLOCKED",
                    "SKIPPED",
                }:
                    evidence_status_error = status_value
                elif status_value is None:
                    evidence_status_error = "null"
                else:
                    evidence_status_error = "invalid"
                raise RuntimeError("Evidence procedure did not return PASS")
            summary["durations_seconds"]["procedure"] = time.monotonic() - procedure_started
        count_started = time.monotonic()
        for item in summary["objects_created"]:
            if item["kind"] != "table":
                continue
            query = f"SELECT COUNT(*) FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{item['name']}"
            statement_counter += 1
            current_statement_index = statement_counter
            current_statement_kind = "TABLE ROW COUNT"
            row = _fetchone(cursor, query)
            if not row or type(row[0]) is not int or row[0] < 0:
                raise RuntimeError("scratch table count query returned an invalid count")
            summary["table_row_counts"].append({"table": item["name"], "row_count": row[0]})
        summary["durations_seconds"]["row_counts"] = time.monotonic() - count_started
        cursor.close()
        summary["status"] = "passed"
    except Exception as error:
        summary["error_class"] = (
            type(error).__name__ if re.fullmatch(r"[A-Za-z][A-Za-z0-9]{0,63}", type(error).__name__) else "RuntimeError"
        )
        error_metadata = _snowflake_error_metadata(error, current_statement_index, current_statement_kind)
        if error_metadata is not None:
            summary.update(error_metadata)
            snowflake_error = True
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                summary["close_error"] = True
        summary["durations_seconds"]["total"] = time.monotonic() - started
        try:
            _write_json(summary_path, summary)
        except Exception:
            return 1
    if summary["status"] != "passed":
        print("QoE v2 SQL check failed.")
        if evidence_status_error is not None:
            print(f"Evidence procedure status: {evidence_status_error}")
            if failed_check_codes:
                print(f"Failed check codes: {', '.join(failed_check_codes)}")
        if snowflake_error:
            errno = summary["error_errno"]
            sqlstate = summary["error_sqlstate"]
            statement_index = summary["failed_statement_index"]
            statement_kind = summary["failed_statement_kind"]
            print(
                "Snowflake error metadata: "
                f"errno={'unknown' if errno is None else errno} "
                f"SQLSTATE={sqlstate or 'unknown'} "
                f"statement_index={statement_index} statement_kind={statement_kind}"
            )
        return 1
    print("QoE v2 SQL check passed.")
    return 0


def cleanup_state(state_path: Path, suffix: str) -> int:
    validate_suffix(suffix)
    if not state_path.exists() and not state_path.is_symlink():
        print("No QoE v2 scratch objects were recorded for cleanup.")
        return 0
    connection = None
    cursor = None
    try:
        state = _load_state(state_path, suffix)
        created = [
            SqlObject(item["kind"], item["name"], item["signature"])
            for item in state["objects"]
            if item["status"] == "created"
        ]
        pending = any(item["status"] == "pending" for item in state["objects"])
        ordered = _ordered_objects(created)
        if ordered:
            connection = _connection_from_environment()
            cursor = connection.cursor()
            _assert_context(cursor)
            statements = cleanup_statements(created, suffix)
            failures = 0
            for obj, statement in zip(ordered, statements):
                try:
                    _execute(cursor, statement, timeout=CLEANUP_TIMEOUT_SECONDS)
                    for item in state["objects"]:
                        if (item["kind"], item["name"], item["signature"]) == (obj.kind, obj.name, obj.signature):
                            item["status"] = "dropped"
                            break
                    _write_json(state_path, state, private=True)
                except Exception:
                    failures += 1
            if failures or pending:
                print("QoE v2 scratch cleanup failed for one or more recorded objects.")
                return 1
        elif pending:
            print("QoE v2 scratch cleanup requires review of an unconfirmed CREATE.")
            return 1
        print("QoE v2 scratch cleanup passed.")
        return 0
    except Exception:
        print("QoE v2 scratch cleanup failed.")
        return 1
    finally:
        if cursor is not None:
            try:
                cursor.close()
            except Exception:
                pass
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass


def validate_inputs(
    pattern: str,
    suffix: str,
    evidence_procedure: str | None,
    repository_root: Path,
    source_sha: str,
    fixtures: str = "",
) -> None:
    validate_suffix(suffix)
    validate_source_sha(source_sha)
    prepared = _prepare_scripts(pattern, repository_root, suffix, fixtures)
    if evidence_procedure:
        if not re.fullmatch(r"QOE_V2_[A-Za-z0-9_]+", evidence_procedure):
            raise ValueError("evidence procedure must be a QOE_V2_ procedure name")
        target = rewrite_qoe_v2_names(evidence_procedure, suffix)
        procedure = next(
            (
                obj
                for _, statements in prepared
                for _, obj, _, _ in statements
                if obj and obj.kind == "procedure" and obj.name == target
            ),
            None,
        )
        if not procedure or procedure.signature:
            raise ValueError("evidence procedure must be a selected zero-argument procedure")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    run_parser = commands.add_parser("run")
    run_parser.add_argument("--scripts", default="db/migrations/R__QOE_V2_*.sql")
    run_parser.add_argument("--fixtures", default="")
    run_parser.add_argument("--suffix", required=True)
    run_parser.add_argument("--evidence-procedure")
    run_parser.add_argument("--summary", type=Path, required=True)
    run_parser.add_argument("--state", type=Path, required=True)
    run_parser.add_argument("--repository-root", type=Path, default=Path.cwd())
    run_parser.add_argument("--source-sha", required=True)
    validate_parser = commands.add_parser("validate")
    validate_parser.add_argument("--scripts", default="db/migrations/R__QOE_V2_*.sql")
    validate_parser.add_argument("--fixtures", default="")
    validate_parser.add_argument("--suffix", required=True)
    validate_parser.add_argument("--evidence-procedure")
    validate_parser.add_argument("--repository-root", type=Path, default=Path.cwd())
    validate_parser.add_argument("--source-sha", required=True)
    cleanup_parser = commands.add_parser("cleanup")
    cleanup_parser.add_argument("--suffix", required=True)
    cleanup_parser.add_argument("--state", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "validate":
        validate_inputs(
            args.scripts,
            args.suffix,
            args.evidence_procedure,
            args.repository_root,
            args.source_sha,
            args.fixtures,
        )
        print("QoE v2 SQL check inputs passed validation.")
        return 0
    if args.command == "run":
        return run_check(
            args.scripts,
            args.suffix,
            args.evidence_procedure,
            args.summary,
            args.state,
            args.repository_root,
            args.source_sha,
            args.fixtures,
        )
    return cleanup_state(args.state, args.suffix)


if __name__ == "__main__":
    raise SystemExit(main())
