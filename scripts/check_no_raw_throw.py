"""Forbid raw `throw` in server/ and iresearch/ -- use the throw macros.

An error names its SQLSTATE where it is raised, and THROW_SQL_ERROR throws the
class that belongs to that SQLSTATE, which is what the handlers catch. An
exception of another type reaches the client as an internal error.

Sanctioned exceptions:
  - `throw;`                            -- a bare rethrow keeps the original
  - `throw irs::ParameterNotResolved`   -- the planner catches this exact type
    (planner.cpp, Planner::CreatePlan) and binds the prepared statement again
    once the parameter values are known, so a bind callback that cannot type an
    unresolved parameter must raise it
  - `throw std::bad_alloc`, `throw std::bad_array_new_length` -- a failed
    allocation, which reaches the client as out of memory
  - `throw ShellExitException`          -- how the shell leaves its commands
  - `throw CudaException`               -- a failure of the GPU: the IVF build
    catches it and finishes on the CPU, so it never reaches the client
  - allowlisted paths below, each a subsystem whose exceptions never reach
    the pg wire.
"""
import re

# Paths (prefix match) whose raw throws are sanctioned.
ALLOWED_PATHS = (
    # Where THROW_SQL_ERROR throws.
    "iresearch/utils/error/sql_exception.cpp",
    # The ES HTTP emulation's typed DslError is thrown and caught within the
    # subsystem and rendered as an ES-style HTTP error body, never a pg error.
    "server/network/http/es/",
    # The error of a socket ends the coroutine that waited for it.
    "server/network/io/asio_awaitable.hpp",
)

THROW_RE = re.compile(r"\bthrow\b\s*(?P<rest>[^\s;]*)")
ALLOWED_RE = re.compile(r"irs::ParameterNotResolved\b|std::bad_(alloc|array_new_length)\b|ShellExitException\b|"
                        r"(cuda::)?CudaException\b")


def check(source):
    if "throw" not in source.text or source.path.startswith(ALLOWED_PATHS):
        return
    for m in THROW_RE.finditer(source.code):
        if m.group("rest") and not ALLOWED_RE.match(m.group("rest")):
            yield source.line(m.start()), (
                f"raw throw of {m.group('rest')}: use THROW_SQL_ERROR(ERR_CODE(ERRCODE_...), ERR_MSG(...)), which "
                "throws the class of its SQLSTATE; scripts/check_no_raw_throw.py lists what is sanctioned")
