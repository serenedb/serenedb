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

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {

static void StructExtractFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<StructExtractBindData>(*func_expr.BindInfo());

  // this should be guaranteed by the binder
  const auto& vec = args.data[0];

  vec.Verify();
  const auto& children = StructVector::GetEntries(vec);
  D_ASSERT(info.index < children.size());
  auto& struct_child = children[info.index];
  result.Reference(struct_child);
  result.Verify();
}

static const child_list_t<LogicalType>& FieldsToExtract(
  const LogicalType& type) {
  if (type.id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }
  if (!StructType::IsStruct(type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("struct_extract can only be used on a STRUCT, not on ",
              type.ToString()));
  }
  auto& fields = StructType::GetChildTypes(type);
  if (fields.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("Can't extract something from an empty struct"));
  }
  return fields;
}

static std::unique_ptr<FunctionData> StructExtractBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  auto& child_type = arguments[0]->GetReturnType();
  auto& struct_children = FieldsToExtract(child_type);
  if (child_type.id() == LogicalTypeId::TUPLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("struct_extract with a string key cannot be used on an unnamed "
              "struct, use a numeric index instead"));
  }
  bound_function.GetArguments()[0] = child_type;

  auto key_val = input.GetNonNullConstant(1);
  D_ASSERT(key_val.type().id() == LogicalTypeId::VARCHAR);
  auto& key_str = StringValue::Get(key_val);
  if (key_str.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Key name for struct_extract must not be empty"));
  }
  auto key = Identifier(key_str);

  LogicalType return_type;
  idx_t key_index = 0;
  bool found_key = false;

  for (size_t i = 0; i < struct_children.size(); i++) {
    auto& child = struct_children[i];
    if (child.first == key) {
      found_key = true;
      key_index = i;
      return_type = child.second;
      break;
    }
  }

  if (!found_key) {
    std::vector<std::string> candidates;
    candidates.reserve(struct_children.size());
    for (auto& struct_child : struct_children) {
      candidates.emplace_back(struct_child.first);
    }
    auto closest_settings = StringUtil::TopNJaroWinkler(candidates, key);
    auto message =
      StringUtil::CandidatesMessage(closest_settings, "Candidate Entries");
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Could not find key ", SQLQuotedIdentifier::ToString(key),
              " in struct\n", message));
  }

  bound_function.SetReturnType(std::move(return_type));
  return StructExtractAtFun::GetBindData(key_index);
}

static std::unique_ptr<FunctionData> StructExtractBindInternal(
  BindScalarFunctionInput& input, bool struct_extract) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  auto& child_type = arguments[0]->GetReturnType();
  auto& struct_children = FieldsToExtract(child_type);
  if (struct_extract && child_type.id() != LogicalTypeId::TUPLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("struct_extract with an integer key can only be used on unnamed "
              "structs, use a string key instead"));
  }
  bound_function.GetArguments()[0] = child_type;

  Value key_val = input.GetConstant(1);
  auto index = key_val.GetValue<int64_t>();
  if (index <= 0 || idx_t(index) > struct_children.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG(
        "Key index ", index,
        " for struct_extract out of range - expected an index between 1 and ",
        struct_children.size()));
  }
  bound_function.SetReturnType(
    struct_children[NumericCast<idx_t>(index - 1)].second);
  return StructExtractAtFun::GetBindData(NumericCast<idx_t>(index - 1));
}

static std::unique_ptr<FunctionData> StructExtractBindIndex(
  BindScalarFunctionInput& input) {
  return StructExtractBindInternal(input, true);
}

static std::unique_ptr<FunctionData> StructExtractAtBind(
  BindScalarFunctionInput& input) {
  return StructExtractBindInternal(input, false);
}

static std::unique_ptr<BaseStatistics> PropagateStructExtractStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& bind_data = input.bind_data;

  auto& info = downCast<StructExtractBindData>(*bind_data);
  auto struct_child_stats = StructStats::GetChildStats(child_stats[0]);
  return struct_child_stats[info.index].ToUnique();
}

std::unique_ptr<FunctionData> StructExtractAtFun::GetBindData(idx_t index) {
  return std::make_unique<StructExtractBindData>(index);
}

ScalarFunction GetKeyExtractFunction() {
  ScalarFunction fun("struct_extract", {}, LogicalType::ANY,
                     StructExtractFunction, StructExtractBind,
                     PropagateStructExtractStats);
  fun.GetSignature()
    .AddParameter("struct", LogicalTypeId::STRUCT)
    .AddParameter("entry", LogicalType::VARCHAR);
  return fun;
}

ScalarFunction GetIndexExtractFunction() {
  ScalarFunction fun("struct_extract", {}, LogicalType::ANY,
                     StructExtractFunction, StructExtractBindIndex,
                     PropagateStructExtractStats);
  fun.GetSignature()
    .AddParameter("tuple", LogicalTypeId::TUPLE)
    .AddParameter("index", LogicalType::BIGINT);
  return fun;
}

ScalarFunction GetExtractAtFunction() {
  ScalarFunction fun("struct_extract_at", {}, LogicalType::ANY,
                     StructExtractFunction, StructExtractAtBind,
                     PropagateStructExtractStats);
  fun.GetSignature()
    .AddParameter("struct", LogicalTypeId::STRUCT)
    .AddParameter("index", LogicalType::BIGINT);
  return fun;
}

std::unique_ptr<Expression> ExtractField(std::unique_ptr<Expression> value,
                                         idx_t field) {
  BoundScalarFunction function(GetExtractAtFunction());
  function.SetReturnType(
    StructType::GetChildType(value->GetReturnType(), field));
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.reserve(2);
  arguments.push_back(std::move(value));
  arguments.push_back(std::make_unique<BoundConstantExpression>(
    Value::BIGINT(static_cast<int64_t>(field + 1))));
  return std::make_unique<BoundFunctionExpression>(
    std::move(function), std::move(arguments),
    StructExtractAtFun::GetBindData(field));
}

ScalarFunctionSet StructExtractFun::GetFunctions() {
  // the arguments and return types are actually set in the binder function
  ScalarFunctionSet struct_extract_set("struct_extract");
  struct_extract_set.AddFunction(GetKeyExtractFunction());
  struct_extract_set.AddFunction(GetIndexExtractFunction());
  return struct_extract_set;
}

ScalarFunction StructExtractAtFun::GetFunction() {
  return GetExtractAtFunction();
}

}  // namespace duckdb
