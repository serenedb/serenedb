////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/scalar/string/regexp.hpp"
#include "server/function/scalar/variant/bind_data.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

VariantExtractBindData::VariantExtractBindData(const std::string& str)
  : FunctionData(), component(str) {}
VariantExtractBindData::VariantExtractBindData(uint32_t index)
  : FunctionData() {
  if (index == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                    ERR_MSG("Extracting index 0 from VARIANT(ARRAY) is "
                            "invalid, indexes are 1-based"));
  }
  component = VariantPathComponent(index - 1);
}

std::unique_ptr<FunctionData> VariantExtractBindData::Copy() const {
  return std::make_unique<VariantExtractBindData>(*this);
}

bool VariantExtractBindData::Equals(const FunctionData& other) const {
  auto& bind_data = downCast<VariantExtractBindData>(other);
  return component == bind_data.component;
}

static std::unique_ptr<BaseStatistics> VariantExtractPropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& bind_data = input.bind_data;

  auto& info = downCast<VariantExtractBindData>(*bind_data);
  auto& variant_stats = child_stats[0];
  const bool is_shredded = VariantStats::IsShredded(variant_stats);
  if (!is_shredded) {
    return nullptr;
  }
  auto& shredded_stats = VariantStats::GetShreddedStats(variant_stats);
  if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
    return nullptr;
  }
  auto found_stats =
    VariantShreddedStats::FindChildStats(shredded_stats, info.component);
  if (!found_stats || !VariantShreddedStats::IsFullyShredded(*found_stats)) {
    return nullptr;
  }

  auto result =
    VariantStats::WrapExtractedFieldAsVariant(variant_stats, *found_stats);
  if (info.component.lookup_mode == VariantChildLookupMode::BY_INDEX) {
    // Element statistics do not account for NULLs from out-of-bounds array
    // indexes.
    result->SetHasNull();
  }
  return result;
}

static std::unique_ptr<FunctionData> VariantExtractBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();

  if (arguments.size() != 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("'variant_extract' expects two arguments, VARIANT "
                            "column and VARCHAR path"));
  }
  const auto& path = *arguments[1];
  if (path.GetReturnType().IsUnknown()) {
    throw irs::ParameterNotResolved{};
  }
  if (path.GetReturnType().id() != LogicalTypeId::VARCHAR &&
      !path.GetReturnType().IsIntegral()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("'variant_extract' expects the second argument to "
                            "be of type VARCHAR or any integer type, not ",
                            path.GetReturnType().ToString()));
  }

  auto constant_arg = input.GetNonNullConstant(1);

  if (constant_arg.type().id() == LogicalTypeId::VARCHAR) {
    return std::make_unique<VariantExtractBindData>(
      constant_arg.GetValue<std::string>());
  } else if (constant_arg.type().IsIntegral()) {
    return std::make_unique<VariantExtractBindData>(
      constant_arg.GetValue<uint32_t>());
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Constant-folded argument was not of type VARCHAR "
                            "or any integer type"));
  }
}

//! FIXME: it could make sense to allow a third argument: 'default'
//! This can currently be achieved with COALESCE(TRY(<extract method>),
//! 'default')
static void VariantExtractFunction(DataChunk& input, ExpressionState& state,
                                   Vector& result) {
  auto count = input.size();

  D_ASSERT(input.ColumnCount() == 2);
  const auto& variant_vec = input.data[0];
  D_ASSERT(variant_vec.GetType() == LogicalType::VARIANT());

  const auto& path = input.data[1];
  D_ASSERT(path.GetVectorType() == VectorType::CONSTANT_VECTOR);
  (void)path;

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<VariantExtractBindData>(*func_expr.BindInfo());
  VariantUtils::VariantExtract(variant_vec, std::span(&info.component, 1),
                               result, count);
}

ScalarFunctionSet VariantExtractFun::GetFunctions() {
  auto variant_type = LogicalType::VARIANT();

  ScalarFunctionSet fun_set;
  ScalarFunction variant_extract("variant_extract", {}, variant_type,
                                 VariantExtractFunction, VariantExtractBind,
                                 VariantExtractPropagateStats);

  variant_extract.GetSignature().AddParameter("input_variant", variant_type);
  variant_extract.GetSignature().AddParameter("field", LogicalType::VARCHAR);
  fun_set.AddFunction(variant_extract);

  variant_extract.GetSignature().GetParameter(1).SetType(LogicalType::UINTEGER);
  variant_extract.GetSignature().GetParameter(1).SetName("index");
  fun_set.AddFunction(variant_extract);
  return fun_set;
}

}  // namespace duckdb
