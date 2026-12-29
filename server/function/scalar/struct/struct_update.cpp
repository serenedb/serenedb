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

#include <absl/algorithm/container.h>

#include <utility>
#include <vector>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

struct StructUpdateBindData final : public FunctionData {
  StructUpdateBindData(LogicalType type, std::vector<idx_t> fields)
    : type(std::move(type)), fields(std::move(fields)) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<StructUpdateBindData>(type, fields);
  }

  bool Equals(const FunctionData& other_p) const override {
    const auto& other = downCast<StructUpdateBindData>(other_p);
    return type == other.type && fields == other.fields;
  }

  bool Updates(idx_t field) const {
    return absl::c_linear_search(fields, field);
  }

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data,
                        const BoundScalarFunction&) {
    const auto& info = downCast<StructUpdateBindData>(*bind_data);
    serializer.WriteProperty(100, "variable_return_type", info.type);
    serializer.WriteProperty(101, "fields", info.fields);
  }

  static std::unique_ptr<FunctionData> Deserialize(Deserializer& deserializer,
                                                   BoundScalarFunction&) {
    auto type =
      deserializer.ReadProperty<LogicalType>(100, "variable_return_type");
    auto fields = deserializer.ReadProperty<std::vector<idx_t>>(101, "fields");
    return std::make_unique<StructUpdateBindData>(std::move(type),
                                                  std::move(fields));
  }

  LogicalType type;
  std::vector<idx_t> fields;
};

}  // namespace

static void StructUpdateFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  const auto& source = args.data[0];
  source.Verify();

  const auto& info = downCast<StructUpdateBindData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  auto& source_entries = StructVector::GetEntries(source);
  auto& result_entries = StructVector::GetEntries(result);
  for (idx_t field = 0; field < source_entries.size(); field++) {
    if (!info.Updates(field)) {
      result_entries[field].Reference(source_entries[field]);
    }
  }
  for (idx_t i = 0; i < info.fields.size(); i++) {
    result_entries[info.fields[i]].Reference(args.data[i + 1]);
  }
}

static std::unique_ptr<FunctionData> StructUpdateBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  if (arguments.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Missing required arguments for struct_update function."));
  }
  for (const auto& argument : arguments) {
    if (argument->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
  }
  if (LogicalTypeId::STRUCT != arguments[0]->GetReturnType().id()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("The first argument to struct_update must be a STRUCT"));
  }
  if (arguments.size() < 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Can't update nothing into a STRUCT"));
  }

  auto new_children = StructType::GetChildTypes(arguments[0]->GetReturnType());
  NameIndex known;
  known.Reserve(new_children.size());
  for (idx_t field_idx = 0; field_idx < new_children.size(); field_idx++) {
    known.Add(new_children[field_idx].first, field_idx);
  }
  irs::containers::FlatHashSet<idx_t> updated;
  std::vector<idx_t> fields;
  fields.reserve(arguments.size() - 1);
  for (idx_t arg_idx = 1; arg_idx < arguments.size(); arg_idx++) {
    auto& argument = *arguments[arg_idx];
    const auto written = input.GetArgumentName(arg_idx);
    const auto field = known.FindListed(written);
    if (!field) {
      fields.push_back(new_children.size());
      new_children.emplace_back(written, argument.GetReturnType());
      continue;
    }
    if (!updated.insert(field.position).second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("Duplicate struct entry name \"", field.name, "\""));
    }
    fields.push_back(field.position);
    new_children[field.position].second = argument.GetReturnType();
  }

  bound_function.SetReturnType(LogicalType::STRUCT(std::move(new_children)));
  return std::make_unique<StructUpdateBindData>(bound_function.GetReturnType(),
                                                std::move(fields));
}

static std::unique_ptr<BaseStatistics> StructUpdateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& expr = input.expr;

  const auto& info = downCast<StructUpdateBindData>(*input.bind_data);
  auto new_stats = StructStats::CreateUnknown(expr.GetReturnType());
  new_stats.Set(StatsInfo::CANNOT_HAVE_NULL_VALUES);

  const auto source_stats = StructStats::GetChildStats(child_stats[0]);
  const auto source_count = StructType::GetChildCount(child_stats[0].GetType());
  for (idx_t field = 0; field < source_count; field++) {
    if (!info.Updates(field)) {
      StructStats::SetChildStats(new_stats, field, source_stats[field]);
    }
  }
  for (idx_t i = 0; i < info.fields.size(); i++) {
    StructStats::SetChildStats(new_stats, info.fields[i], child_stats[i + 1]);
  }

  return new_stats.ToUnique();
}

static std::unique_ptr<ParsedExpression> StructUpdateUnbind(
  FunctionUnbindInput& input) {
  const auto& info =
    downCast<StructUpdateBindData>(*input.expression.BindInfo());
  std::vector<FunctionArgument> arguments;
  for (idx_t i = 0; i < input.children.size(); i++) {
    auto name = i == 0
                  ? Identifier()
                  : StructType::GetChildName(info.type, info.fields[i - 1]);
    arguments.emplace_back(std::move(name), std::move(input.children[i]));
  }
  return FunctionExpression::Builtin(
    input.expression.Function().GetDefinition()->name, std::move(arguments));
}

ScalarFunction StructUpdateFun::GetFunction() {
  ScalarFunction fun({}, LogicalTypeId::STRUCT, StructUpdateFunction,
                     StructUpdateBind, StructUpdateStats);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.GetSignature()
    .AddParameter("struct", LogicalType::ANY)
    .AddKwargs("kwargs", LogicalType::ANY);
  fun.GetProperties().SetRequiresExpressionNames(true);
  fun.SetUnbindCallback(StructUpdateUnbind);
  fun.SetSerializeCallback(StructUpdateBindData::Serialize);
  fun.SetDeserializeCallback(StructUpdateBindData::Deserialize);
  return fun;
}

}  // namespace duckdb
