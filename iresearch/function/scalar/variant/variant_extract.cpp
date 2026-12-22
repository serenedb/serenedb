#include "iresearch/function/scalar/variant_path_function.hpp"
#include "iresearch/function/scalar/variant_functions.hpp"
#include "iresearch/function/scalar/variant_utils.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/variant_stats.hpp"

namespace duckdb {

VariantExtractBindData::VariantExtractBindData(const std::string &str) : FunctionData(), component(str) {
}
VariantExtractBindData::VariantExtractBindData(uint32_t index) : FunctionData() {
	if (index == 0) {
		throw BinderException("Extracting index 0 from VARIANT(ARRAY) is invalid, indexes are 1-based");
	}
	component = VariantPathComponent(index - 1);
}

std::unique_ptr<FunctionData> VariantExtractBindData::Copy() const {
	return std::make_unique<VariantExtractBindData>(*this);
}

bool VariantExtractBindData::Equals(const FunctionData &other) const {
	auto &bind_data = other.Cast<VariantExtractBindData>();
	return component == bind_data.component;
}

static std::unique_ptr<BaseStatistics> VariantExtractPropagateStats(ClientContext &context, FunctionStatisticsInput &input) {
	auto &child_stats = input.child_stats;
	auto &bind_data = input.bind_data;

	auto &info = bind_data->Cast<VariantExtractBindData>();
	auto &variant_stats = child_stats[0];
	const bool is_shredded = VariantStats::IsShredded(variant_stats);
	if (!is_shredded) {
		return nullptr;
	}
	auto &shredded_stats = VariantStats::GetShreddedStats(variant_stats);
	if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
		return nullptr;
	}
	auto found_stats = VariantShreddedStats::FindChildStats(shredded_stats, info.component);
	if (!found_stats || !VariantShreddedStats::IsFullyShredded(*found_stats)) {
		return nullptr;
	}

	auto result = VariantStats::WrapExtractedFieldAsVariant(variant_stats, *found_stats);
	if (info.component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
		// Element statistics do not account for NULLs from out-of-bounds array indexes.
		result->SetHasNull();
	}
	return result;
}

static std::unique_ptr<FunctionData> VariantExtractBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();

	if (arguments.size() != 2) {
		throw BinderException("'variant_extract' expects two arguments, VARIANT column and VARCHAR path");
	}
	const auto &path = *arguments[1];
	if (path.GetReturnType().id() != LogicalTypeId::VARCHAR && !path.GetReturnType().IsIntegral()) {
		throw BinderException(
		    "'variant_extract' expects the second argument to be of type VARCHAR or any integer type, not %s",
		    path.GetReturnType().ToString());
	}

	auto constant_arg = input.GetNonNullConstant(1);

	if (constant_arg.type().id() == LogicalTypeId::VARCHAR) {
		return std::make_unique<VariantExtractBindData>(constant_arg.GetValue<std::string>());
	} else if (constant_arg.type().IsIntegral()) {
		return std::make_unique<VariantExtractBindData>(constant_arg.GetValue<uint32_t>());
	} else {
		throw InternalException("Constant-folded argument was not of type VARCHAR or any integer type");
	}
}

//! FIXME: it could make sense to allow a third argument: 'default'
//! This can currently be achieved with COALESCE(TRY(<extract method>), 'default')
static void VariantExtractFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	auto count = input.size();

	D_ASSERT(input.ColumnCount() == 2);
	const auto &variant_vec = input.data[0];
	D_ASSERT(variant_vec.GetType() == LogicalType::VARIANT());

	const auto &path = input.data[1];
	D_ASSERT(path.GetVectorType() == VectorType::CONSTANT_VECTOR);
	(void)path;

	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<VariantExtractBindData>();
	VariantUtils::VariantExtract(variant_vec, {info.component}, result, count);
}

ScalarFunctionSet VariantExtractFun::GetFunctions() {
	auto variant_type = LogicalType::VARIANT();

	ScalarFunctionSet fun_set;
	ScalarFunction variant_extract("variant_extract", {}, variant_type, VariantExtractFunction, VariantExtractBind,
	                               VariantExtractPropagateStats);

	variant_extract.GetSignature().AddParameter("input_variant", variant_type);
	variant_extract.GetSignature().AddParameter("field", LogicalType::VARCHAR);
	fun_set.AddFunction(variant_extract);

	variant_extract.GetSignature().GetParameter(1).SetType(LogicalType::UINTEGER);
	variant_extract.GetSignature().GetParameter(1).SetName("index");
	fun_set.AddFunction(variant_extract);
	return fun_set;
}

} // namespace duckdb
