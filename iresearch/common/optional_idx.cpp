#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

void optional_idx::ThrowInvalidInitialization() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("optional_idx cannot be initialized with an invalid index"));
}

void optional_idx::ThrowNotSet() {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
	                ERR_MSG("Attempting to get the index of an optional_idx that is not set"));
}

} // namespace duckdb
