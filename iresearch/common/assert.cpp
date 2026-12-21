#include "iresearch/common/assert.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

void DuckDBAssertInternal(const char *condition_name, const char *file, int linenr) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Assertion triggered in file \"", file, "\" on line ", linenr, ": ", condition_name));
}

} // namespace duckdb
