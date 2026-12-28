#include "iresearch/common/memory_safety.hpp"

#include "iresearch/common/exception.hpp"

namespace duckdb {

void ThrowOptionalPointerNotSet() {
	throw InternalException("Attempting to dereference an optional pointer that is not set");
}

} // namespace duckdb
