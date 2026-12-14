#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

void DuckDBAssertInternal(const char *condition_name, const char *file, int linenr) {
	throw InternalException("Assertion triggered in file \"%s\" on line %d: %s", file, linenr, condition_name);
}

} // namespace duckdb
