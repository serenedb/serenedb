"""Forbid raw `throw` in server/ -- use the throw macros.

A raw exception loses its PG sqlstate on the way to the client: only a typed
irs::SqlException (built by THROW_SQL_ERROR) carries the
errcode/detail/hint through ErrorData::Throw() to the wire, while anything
else is flattened through a lossy per-type mapping. Server code must not
`throw` directly.

Sanctioned exceptions:
  - `throw;`                            -- a bare rethrow keeps the original
  - `throw irs::SqlException{...}`      -- the typed wire exception itself
  - `throw duckdb::NotImplementedException` -- DuckDB catches this exact type
    to decide a plan is not serializable (logical_operator.cpp,
    LogicalOperator::Serialize and ToString), so our table function's
    serialize / deserialize callbacks must raise it for the fallback to run;
    anything else aborts the query instead
  - `throw duckdb::ParameterNotResolvedException` -- DuckDB's planner catches
    this exact type (planner.cpp, Planner::CreatePlan) and binds the prepared
    statement again once the parameter values are known, so a bind callback
    that cannot type an unresolved parameter must raise it
  - allowlisted paths below, each a subsystem whose exceptions never reach
    the pg wire.
"""
import re

# Paths (prefix match) whose raw throws are sanctioned.
ALLOWED_PATHS = (
    # asio coroutine resume seam: rethrows the operation's error_code as
    # asio's own system_error inside the awaitable machinery.
    "server/network/asio_awaitable.hpp",
    # The ES HTTP emulation's typed DslError is thrown and caught within the
    # subsystem and rendered as an ES-style HTTP error body, never a pg error.
    "server/network/http/es/",
)

THROW_RE = re.compile(r"\bthrow\b\s*(?P<rest>[^\s;]*)")
ALLOWED_EXPRS = (
    "irs::SqlException",
    "duckdb::NotImplementedException",
    "duckdb::ParameterNotResolvedException",
)


def check(source):
    if "throw" not in source.text or source.path.startswith(ALLOWED_PATHS):
        return
    for m in THROW_RE.finditer(source.code):
        if m.group("rest") and not m.group("rest").startswith(ALLOWED_EXPRS):
            yield source.line(m.start()), (
                f"raw throw of {m.group('rest')}: use THROW_SQL_ERROR(ERR_CODE(ERRCODE_...), ERR_MSG(...)), so the PG "
                "sqlstate survives to the client; scripts/check_no_raw_throw.py lists what is sanctioned")
