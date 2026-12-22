#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

void DuckDBAssertInternal(const char *condition_name, const char *file, int linenr) {
	throw InternalException("Assertion triggered in file \"%s\" on line %d: %s", file, linenr, condition_name);
}

} // namespace duckdb
