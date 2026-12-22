#include "iresearch/common/limits.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"

namespace duckdb {

bool VectorOperations::TryCast(CastFunctionSet &set, GetCastFunctionInput &input, Vector &source, Vector &result,
                               idx_t count, std::string *error_message, bool strict, const bool nullify_parent) {
	auto cast_function = set.GetCastFunction(source.GetType(), result.GetType(), input);
	std::unique_ptr<FunctionLocalState> local_state;
	if (cast_function.HasInitLocalState()) {
		CastLocalStateParameters lparameters(input.context, input.allocator, cast_function.GetCastData());
		local_state = cast_function.InitLocalState(lparameters);
	}
	CastParameters parameters(cast_function.GetCastData().get(), strict, error_message, local_state.get(),
	                          nullify_parent);
	return cast_function.Cast(source, result, count, parameters);
}

bool VectorOperations::DefaultTryCast(Vector &source, Vector &result, idx_t count, std::string *error_message, bool strict) {
	CastFunctionSet set;
	GetCastFunctionInput input;
	return VectorOperations::TryCast(set, input, source, result, count, error_message, strict);
}

void VectorOperations::DefaultCast(Vector &source, Vector &result, idx_t count, bool strict) {
	VectorOperations::DefaultTryCast(source, result, count, nullptr, strict);
}

} // namespace duckdb
