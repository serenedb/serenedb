#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"

namespace duckdb {

BoundCastInfo DefaultCasts::TypeCastSwitch(BindCastInput &input, const LogicalType &source, const LogicalType &target) {
	// now switch on the result type
	if (target == LogicalType::VARCHAR) {
		// type to varchar
		return BoundCastInfo(&VectorCastHelpers::StringCast<string_t, duckdb::CastFromType>);
	}
	return nullptr;
}

} // namespace duckdb
