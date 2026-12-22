#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/variant/variant_normalize.hpp"

namespace duckdb {

static void VariantNormalizeFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	D_ASSERT(input.ColumnCount() == 1);
	const auto &variant_vec = input.data[0];
	VariantNormalizer::Normalize(variant_vec, result);
}

static std::unique_ptr<BaseStatistics> VariantNormalizeStats(ClientContext &context, FunctionStatisticsInput &input) {
	// variant_normalize re-encodes the VARIANT in a canonical binary form, but does not change any values
	return input.child_stats[0].ToUnique();
}

ScalarFunction VariantNormalizeFun::GetFunction() {
	auto variant_type = LogicalType::VARIANT();
	ScalarFunction fun("variant_normalize", {}, variant_type, VariantNormalizeFunction, nullptr, VariantNormalizeStats);
	fun.GetSignature().AddParameter("input_variant", variant_type);
	fun.SetFallible();
	return fun;
}

} // namespace duckdb
