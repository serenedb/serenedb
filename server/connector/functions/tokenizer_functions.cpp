////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "connector/functions/tokenizer_functions.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry_retriever.hpp>
#include <duckdb/catalog/entry_lookup_info.hpp>
#include <duckdb/catalog/permissions.hpp>
#include <duckdb/catalog/role_graph.hpp>
#include <duckdb/catalog/standard_entry.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/common/vector_operations/unary_executor.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/combine_types_rule.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/function_set.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/database_manager.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/lambda_expression.hpp>
#include <duckdb/parser/expression/type_expression.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_binder/constant_binder.hpp>
#include <iresearch/analysis/sql_tokenizer.hpp>
#include <iresearch/analysis/token_type.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/tokenizer_pool.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/entry/tokenizer.h"
#include "catalog/persistence/blob.h"
#include "connector/common.h"
#include "connector/functions/list_token_sink.hpp"
#include "connector/geo_validate.h"
#include "connector/index_expression.hpp"
#include "connector/term_dict.h"
#include "pg/connection_context.h"
#include "pg/option_help.h"
#include "pg/tokenizer_options.h"
#include "pg/tsdictionary.h"

namespace sdb::connector {
namespace {

const duckdb::LogicalType& StringListType() {
  static const duckdb::LogicalType type = duckdb::LogicalType::UNION(
    {{"str", duckdb::LogicalType::VARCHAR},
     {"list", duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)}});
  return type;
}

duckdb::LogicalType ParameterType(const pg::OptionInfo& info) {
  switch (info.type) {
    case pg::OptionInfo::Type::Boolean:
      return duckdb::LogicalType::BOOLEAN;
    case pg::OptionInfo::Type::Integer:
      return duckdb::LogicalType::INTEGER;
    case pg::OptionInfo::Type::Double:
      return duckdb::LogicalType::DOUBLE;
    case pg::OptionInfo::Type::String:
    case pg::OptionInfo::Type::Character:
      return duckdb::LogicalType::VARCHAR;
    case pg::OptionInfo::Type::StringList:
      return StringListType();
    case pg::OptionInfo::Type::Lambda:
      return duckdb::LogicalType::LAMBDA;
  }
  return duckdb::LogicalType::VARCHAR;
}

}  // namespace

duckdb::Value DefaultValue(const pg::OptionInfo& info) {
  switch (info.type) {
    case pg::OptionInfo::Type::Boolean:
      return duckdb::Value::BOOLEAN(info.GetDefaultValue<bool>());
    case pg::OptionInfo::Type::Integer:
      return duckdb::Value::INTEGER(info.GetDefaultValue<int>());
    case pg::OptionInfo::Type::Double:
      return duckdb::Value::DOUBLE(info.GetDefaultValue<double>());
    case pg::OptionInfo::Type::String:
      return duckdb::Value{info.GetDefaultValue<std::string>()};
    case pg::OptionInfo::Type::Character:
      return duckdb::Value{std::string(1, info.GetDefaultValue<char>())};
    case pg::OptionInfo::Type::StringList:
      return duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, {});
    case pg::OptionInfo::Type::Lambda:
      return duckdb::Value{};
  }
  return duckdb::Value{};
}

namespace {

std::vector<pg::OptionInfo> SignatureOptions(const pg::OptionGroup& group) {
  auto options = group.FlatOptions();
  std::erase_if(options, [](const pg::OptionInfo& info) {
    return info.type == pg::OptionInfo::Type::Lambda;
  });
  return options;
}

bool TakesLambda(const pg::OptionGroup& group) {
  return absl::c_any_of(group.FlatOptions(), [](const pg::OptionInfo& info) {
    return info.type == pg::OptionInfo::Type::Lambda;
  });
}

const pg::OptionGroup* FindTemplate(std::string_view name) {
  for (const auto& group : pg::tokenizer_options::kTokenizerSubgroups) {
    if (IsUserTemplate(group) && ConstructorName(group) == name) {
      return &group;
    }
  }
  return nullptr;
}

const pg::OptionGroup& FindConstructorGroup(std::string_view name) {
  const auto* group = FindTemplate(name);
  SDB_ASSERT(group);
  return *group;
}

void Put(pg::Options& options, std::string_view key, duckdb::Value value) {
  options.try_emplace(key, std::make_unique<duckdb::Value>(std::move(value)));
}

struct TokenizerFunctionBindData final : public duckdb::FunctionData {
  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool;
  bool needs_context = false;

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto copy = duckdb::make_uniq<TokenizerFunctionBindData>();
    copy->pool = pool;
    copy->needs_context = needs_context;
    return copy;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return pool == other.Cast<TokenizerFunctionBindData>().pool;
  }
};

struct TokenizerFunctionLocalState final : public duckdb::FunctionLocalState {
  irs::analysis::TokenizerPool::Lease wrapper;
  irs::TokenSink writer;
  std::vector<duckdb::string_t> tokens;
};

duckdb::unique_ptr<duckdb::FunctionLocalState> InitLocalState(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::optional_ptr<const duckdb::FunctionData> bind_data) {
  const auto& data = bind_data->Cast<TokenizerFunctionBindData>();
  auto local = duckdb::make_uniq<TokenizerFunctionLocalState>();
  local->wrapper = irs::analysis::TokenizerPool::Acquire(
    data.pool, data.needs_context || state.HasClientContext()
                 ? &state.GetClientContext()
                 : nullptr);
  return local;
}

TokenizerFunctionLocalState& LocalState(duckdb::ExpressionState& state) {
  return duckdb::ExecuteFunctionState::GetFunctionState(state)
    ->Cast<TokenizerFunctionLocalState>();
}

template<duckdb::idx_t ValueArg>
void TokenizeValues(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                    duckdb::Vector& result) {
  auto& local = LocalState(state);
  TokenizeRows(*local.wrapper, local.writer, args.data[ValueArg], args.size(),
               result);
}

template<duckdb::idx_t ValueArg>
void TokenizeLists(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                   duckdb::Vector& result) {
  auto& local = LocalState(state);
  TokenizeListRows(*local.wrapper, local.writer, args.data[ValueArg],
                   args.size(), result);
}

template<duckdb::idx_t ValueArg>
void TokenizeTokenLists(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  auto& local = LocalState(state);
  const auto count = static_cast<uint32_t>(args.size());
  auto& input = args.data[ValueArg];
  duckdb::UnifiedVectorFormat lists;
  input.ToUnifiedFormat(lists);
  const auto* entries =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(lists);
  duckdb::UnifiedVectorFormat elements;
  duckdb::ListVector::GetChild(input).ToUnifiedFormat(elements);
  const auto* members =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(elements);

  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  duckdb::ListVector::SetListSize(result, 0);
  ListTokenSink sink{
    result, duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result),
    duckdb::FlatVector::ValidityMutable(result), local.writer};
  sink.ResetRows(count);
  auto& tokens = local.tokens;
  sink.FillTokenLists(*local.wrapper, [&](auto&& fill) {
    for (uint32_t r = 0; r < count; ++r) {
      const auto idx = lists.sel->get_index(r);
      if (!lists.validity.RowIsValid(idx)) {
        sink.SetNull(r);
        continue;
      }
      const auto& entry = entries[idx];
      tokens.clear();
      for (duckdb::idx_t k = 0; k < entry.length; ++k) {
        const auto m = elements.sel->get_index(entry.offset + k);
        if (elements.validity.RowIsValid(m)) {
          tokens.push_back(members[m]);
        }
      }
      if (!tokens.empty()) {
        fill(r, std::span<const duckdb::string_t>{tokens});
      }
    }
  });
}

bool IsTokenizerType(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::VARCHAR && type.HasAlias() &&
         type.GetAlias() == kTokenizerValueTypeName;
}

bool IsLambdaSourceType(const duckdb::LogicalType& type) {
  static const auto kLambdaSource =
    duckdb::FunctionSignature::LambdaSourceType();
  return type.id() == duckdb::LogicalTypeId::VARCHAR && type.HasAlias() &&
         type == kLambdaSource;
}

bool IsTokenizerList(const duckdb::LogicalType& type) {
  if (type.id() != duckdb::LogicalTypeId::LIST) {
    return false;
  }
  const auto& element = duckdb::ListType::GetChildType(type);
  return IsTokenizerType(element) || IsLambdaSourceType(element);
}

duckdb::LogicalType TextValueType(duckdb::ClientContext& context,
                                  std::string_view operation,
                                  const duckdb::LogicalType& value) {
  if (IsTokenizerType(value) || IsTokenizerList(value)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG(operation, ": takes text or bytes, not a ",
                            kTokenizerValueTypeName));
  }
  switch (value.id()) {
    case duckdb::LogicalTypeId::BLOB:
      return duckdb::LogicalType::BLOB;
    case duckdb::LogicalTypeId::VARCHAR:
      return duckdb::LogicalType::VARCHAR;
    case duckdb::LogicalTypeId::LIST:
    case duckdb::LogicalTypeId::ARRAY:
      switch (irs::analysis::ElementType(value).id()) {
        case duckdb::LogicalTypeId::BLOB:
          return duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB);
        case duckdb::LogicalTypeId::VARCHAR:
          return duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
        default:
          break;
      }
      break;
    default:
      break;
  }
  for (const auto& accepted :
       {duckdb::LogicalType{duckdb::LogicalType::VARCHAR},
        duckdb::LogicalType{duckdb::LogicalType::BLOB},
        duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
        duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB)}) {
    if (duckdb::CastFunctionSet::ImplicitCastCost(context, value, accepted) >=
        0) {
      return accepted;
    }
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG(operation, ": takes text or bytes, not ",
            duckdb::LogicalType::NormalizeType(value).ToString()));
}

duckdb::LogicalType GeoValueType(std::string_view operation,
                                 pg::TemplateInput input,
                                 const duckdb::LogicalType& value) {
  if (value.id() != duckdb::LogicalTypeId::GEOMETRY) {
    return duckdb::LogicalType::JSON();
  }
  if (input == pg::TemplateInput::JsonOrGeometry) {
    ValidateGeometryCRS84(value, operation);
  }
  return value;
}

struct GivenOption {
  std::string_view name;
  duckdb::Value value;
  bool defaulted;
};

std::vector<GivenOption> GatherOptions(duckdb::BindScalarFunctionInput& input,
                                       std::string_view name,
                                       std::span<const pg::OptionInfo> flat,
                                       duckdb::idx_t first) {
  std::vector<GivenOption> given;
  for (size_t i = 0; i < flat.size(); ++i) {
    auto& arg = *input.GetArguments()[first + i];
    if (arg.HasParameter() || !arg.IsFoldable()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(name, "(): option \"", flat[i].name, "\" must be a constant"));
    }
    auto read = input.TryGetConstant(first + i);
    if (!read) {
      const auto& written = duckdb::BoundCastExpression::IsCast(arg)
                              ? duckdb::BoundCastExpression::Child(
                                  arg.Cast<duckdb::BoundFunctionExpression>())
                              : arg;
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(flat[i].ErrorMessage(absl::StrCat(name, "()"),
                                     duckdb::ExpressionExecutor::EvaluateScalar(
                                       input.GetClientContext(), written)
                                       .ToString())));
    }
    auto value = std::move(*read);
    if (value.type().id() == duckdb::LogicalTypeId::UNION && !value.IsNull()) {
      value = duckdb::UnionValue::GetValue(value);
    }
    const bool names_server_file =
      flat[i].name == pg::tokenizer_options::kStopwordsPath.name ||
      flat[i].name == pg::tokenizer_options::kModelLocation.name;
    if (names_server_file && !value.IsNull() &&
        !duckdb::StringValue::Get(value).empty() &&
        !duckdb::Check<duckdb::AclMode::Usage>(
          input.GetClientContext(),
          input.HasBinder() ? input.GetBinder().ActsAs() : input.Role(),
          duckdb::PrivilegeTarget::Role(
            duckdb::RoleCapability::ReadServerFiles))) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INSUFFICIENT_PRIVILEGE),
        ERR_MSG("permission denied to use option \"", flat[i].name, "\""),
        ERR_DETAIL("Only roles with privileges of the "
                   "\"pg_read_server_files\" role may reference server "
                   "files."));
    }
    if (flat[i].IsRequired()) {
      if (!value.IsNull()) {
        given.push_back({flat[i].name, std::move(value), false});
      }
      continue;
    }
    auto fallback = DefaultValue(flat[i]);
    const bool defaulted = value.IsNull() || value == fallback;
    given.push_back({flat[i].name,
                     defaulted ? std::move(fallback) : std::move(value),
                     defaulted});
  }
  return given;
}

std::string Definition(std::string_view name, std::string_view first,
                       std::span<const GivenOption> given, bool full) {
  auto definition = absl::StrCat(name, "(", first);
  for (const auto& [option, value, defaulted] : given) {
    if (defaulted && !full) {
      continue;
    }
    absl::StrAppend(&definition, definition.back() == '(' ? "" : ", ", option,
                    " := ", value.ToSQLString());
  }
  definition.push_back(')');
  return definition;
}

pg::Options ToOptions(std::vector<GivenOption> given) {
  pg::Options options;
  for (auto& [name, value, defaulted] : given) {
    if (!defaulted) {
      Put(options, name, std::move(value));
    }
  }
  return options;
}

template<duckdb::idx_t ValueArg>
duckdb::unique_ptr<duckdb::FunctionData> ApplyPool(
  duckdb::BoundScalarFunction& fn,
  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool, bool needs_context,
  bool token_lists) {
  fn.SetReturnType(
    duckdb::LogicalType::LIST(duckdb::LogicalType{pool->Config().term_type}));
  if (fn.GetArguments()[ValueArg].id() != duckdb::LogicalTypeId::LIST) {
    fn.SetFunctionCallback(TokenizeValues<ValueArg>);
  } else if (token_lists) {
    fn.SetFunctionCallback(TokenizeTokenLists<ValueArg>);
  } else {
    fn.SetFunctionCallback(TokenizeLists<ValueArg>);
  }
  fn.SetInitStateCallback(InitLocalState);

  auto bind = duckdb::make_uniq<TokenizerFunctionBindData>();
  bind->pool = std::move(pool);
  bind->needs_context = needs_context;
  return bind;
}

void SerializeLexize(
  duckdb::Serializer& serializer,
  const duckdb::optional_ptr<const duckdb::FunctionData> bind_data,
  const duckdb::BoundScalarFunction& /*fn*/) {
  const auto& data = bind_data->Cast<TokenizerFunctionBindData>();
  serializer.WriteProperty(100, "needs_context", data.needs_context);
  serializer.WriteProperty(101, "tokenizer",
                           catalog::persistence::Pack(data.pool->Config()));
}

duckdb::unique_ptr<duckdb::FunctionData> ApplyLexizePool(
  duckdb::BoundScalarFunction& fn,
  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool, bool needs_context) {
  fn.SetSerializeCallback(SerializeLexize);
  return ApplyPool<1>(fn, std::move(pool), needs_context, false);
}

duckdb::shared_ptr<irs::analysis::TokenizerPool> BindPool(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const duckdb::LogicalType& input, std::string_view definition, bool binds_sql,
  absl::FunctionRef<irs::analysis::TokenizerOptions()> options) {
  auto& db = duckdb::DatabaseInstance::GetDatabase(context);

  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool;
  bool built = false;
  if (binds_sql) {
    auto bound = BindOptions(context, options(), input);
    pool =
      irs::analysis::TokenizerPool::Get(db, catalog::BoundPoolKey(bound), [&] {
        built = true;
        return std::move(bound);
      });
  } else {
    pool = irs::analysis::TokenizerPool::Get(
      db,
      absl::StrCat(definition, std::string_view{"\0", 1},
                   static_cast<uint32_t>(input.id()),
                   input.IsJSONType() ? "j" : ""),
      [&] {
        built = true;
        return BindOptions(context, options(), input);
      });
  }
  if (built) {
    const auto probe = irs::analysis::TokenizerPool::Acquire(pool, context);
  }
  if (binds_sql) {
    fn.SetFallible();
  }
  return pool;
}

void ResolveValueType(duckdb::ResolveScalarFunctionTypesInput& input) {
  auto& fn = input.GetBoundFunction();
  const std::string name = fn.GetName().GetIdentifierName();
  const auto operation = absl::StrCat(name, "()");
  const auto& value = input.GetArgumentType(0);
  const auto kind = FindConstructorGroup(name).input;
  fn.GetArguments()[0] =
    kind == pg::TemplateInput::Text
      ? TextValueType(input.GetClientContext(), operation, value)
      : GeoValueType(operation, kind, value);
}

duckdb::unique_ptr<duckdb::FunctionData> Bind(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& fn = input.GetBoundFunction();
  const std::string name = fn.GetName().GetIdentifierName();
  const auto& group = FindConstructorGroup(name);
  const auto flat = SignatureOptions(group);
  SDB_ASSERT(input.GetArguments().size() == flat.size() + 1);
  const bool wrapper = group.kind == pg::TemplateKind::Wrapper;
  auto given = GatherOptions(input, name, flat, 1);
  const auto definition = Definition(
    name,
    wrapper ? absl::StrCat(pg::tokenizer_options::kKeywordGroup.name, "()")
            : std::string{},
    given, false);
  auto pool = BindPool(
    context, fn, irs::analysis::ElementType(fn.GetArguments()[0]), definition,
    false, [&] {
      const auto operation = absl::StrCat(name, "()");
      pg::TokenizerOptionsList children;
      if (wrapper) {
        children.emplace_back(
          std::make_unique<irs::analysis::TokenizerOptions>(pg::BuildStage(
            pg::tokenizer_options::kKeywordGroup.name, {}, {}, operation)));
      }
      return pg::BuildStage(group.name, ToOptions(std::move(given)),
                            std::move(children), operation);
    });
  return ApplyPool<0>(fn, std::move(pool), false, wrapper);
}

struct TokenizerValue {
  std::string definition;
  std::string full_definition;
  irs::analysis::TokenizerOptions options;
};

struct TokenizerValueBindData final : public duckdb::FunctionData {
  TokenizerValue value;

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto copy = duckdb::make_uniq<TokenizerValueBindData>();
    copy->value = {.definition = value.definition,
                   .full_definition = value.full_definition,
                   .options = irs::analysis::Clone(value.options)};
    return copy;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return value.definition ==
           other.Cast<TokenizerValueBindData>().value.definition;
  }
};

const duckdb::shared_ptr<duckdb::ScalarFunctionInfo>& ConstructorInfo() {
  static const auto kInfo =
    duckdb::make_shared_ptr<duckdb::ScalarFunctionInfo>();
  return kInfo;
}

void ConstructTokenizer(duckdb::DataChunk& /*args*/,
                        duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  const auto& value = state.expr.Cast<duckdb::BoundFunctionExpression>()
                        .BindInfo()
                        ->Cast<TokenizerValueBindData>()
                        .value;
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::GetData<duckdb::string_t>(result)[0] =
    duckdb::StringVector::AddString(result, value.definition);
}

std::vector<pg::OptionInfo> ConstructorOptions(const pg::OptionGroup& group) {
  auto options = SignatureOptions(group);
  absl::c_stable_partition(
    options, [](const pg::OptionInfo& info) { return info.IsRequired(); });
  return options;
}

duckdb::unique_ptr<duckdb::Expression> TokenizerConstant(
  const TokenizerValue& value) {
  return duckdb::make_uniq<duckdb::BoundConstantExpression>(
    duckdb::Value{value.full_definition}.WithType(TokenizerType()));
}

TokenizerValueBindData* ConstructedValue(duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
  if (call.Function().GetFunctionInfo() != ConstructorInfo()) {
    return nullptr;
  }
  return &call.BindInfoMutable().write().Cast<TokenizerValueBindData>();
}

TokenizerValue TakeValueFrom(duckdb::ClientContext& context,
                             duckdb::optional_ptr<duckdb::Binder> binder,
                             duckdb::unique_ptr<duckdb::Expression>& expr,
                             std::string_view operation);

TokenizerValue MakeUnion(std::vector<TokenizerValue> branches) {
  constexpr std::string_view kOperation = "[...]";
  SDB_ASSERT(!branches.empty());
  TokenizerValue value;
  value.definition = "[";
  value.full_definition = "[";
  pg::TokenizerOptionsList children;
  for (auto& branch : branches) {
    const std::string_view separator = value.definition.size() == 1 ? "" : ", ";
    absl::StrAppend(&value.definition, separator, branch.definition);
    absl::StrAppend(&value.full_definition, separator, branch.full_definition);
    children.push_back(std::make_unique<irs::analysis::TokenizerOptions>(
      std::move(branch.options)));
  }
  value.definition.push_back(']');
  value.full_definition.push_back(']');
  value.options = pg::BuildStage(irs::analysis::UnionTokenizer::type_name(), {},
                                 std::move(children), kOperation);
  return value;
}

duckdb::BoundFunctionExpression* TokenizerListValue(duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
  if (duckdb::BoundCastExpression::IsCast(call)) {
    return IsTokenizerType(call.GetReturnType())
             ? TokenizerListValue(
                 *duckdb::BoundCastExpression::ChildMutable(call))
             : nullptr;
  }
  return IsTokenizerList(call.GetReturnType()) &&
             call.Function().GetName().GetIdentifierName() == "list_value"
           ? &call
           : nullptr;
}

constexpr std::string_view kListValue = "list_value";

const duckdb::FunctionExpression* AsCall(const duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::FUNCTION) {
    return nullptr;
  }
  const auto& fn = expr.Cast<duckdb::FunctionExpression>();
  return fn.IsOperator() ? nullptr : &fn;
}

bool IsPlainCall(const duckdb::FunctionExpression& fn) {
  const auto& qualified = fn.GetQualifiedName();
  return qualified.Catalog().empty() && qualified.Schema().empty();
}

std::string LowerName(const duckdb::FunctionExpression& fn) {
  return absl::AsciiStrToLower(fn.FunctionName().GetIdentifierName());
}

bool IsPipe(const duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::FUNCTION) {
    return false;
  }
  const auto& fn = expr.Cast<duckdb::FunctionExpression>();
  return fn.IsOperator() && fn.GetArguments().size() == 2 &&
         fn.FunctionName().GetIdentifierName() == "|";
}

const pg::OptionGroup* AsTemplateCall(const duckdb::ParsedExpression& expr) {
  const auto* fn = AsCall(expr);
  return fn && IsPlainCall(*fn) ? FindTemplate(LowerName(*fn)) : nullptr;
}

const duckdb::FunctionExpression* AsListLiteral(
  const duckdb::ParsedExpression& expr) {
  const auto* fn = AsCall(expr);
  return fn && IsPlainCall(*fn) && LowerName(*fn) == kListValue ? fn : nullptr;
}

void RejectNestedAnalyzers(const duckdb::ParsedExpression& expr) {
  if (const auto* group = AsTemplateCall(expr)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("\"", ConstructorName(*group),
              "\" is a text search template and cannot be nested inside "
              "an SQL expression"),
      ERR_HINT("chain analyzers with |, or call the SQL function as main.",
               ConstructorName(*group), "(...)"));
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expr, [](const duckdb::ParsedExpression& child) {
      if (IsPipe(child)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("analyzers cannot be nested inside an SQL expression"),
          ERR_HINT("chain analyzers with |"));
      }
      RejectNestedAnalyzers(child);
    });
}

bool IsColumn(const duckdb::ParsedExpression& expr, std::string_view name) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
    return false;
  }
  const auto& names = expr.Cast<duckdb::ColumnRefExpression>().ColumnNames();
  return names.size() == 1 &&
         absl::EqualsIgnoreCase(names[0].GetIdentifierName(), name);
}

bool RenameParameter(duckdb::unique_ptr<duckdb::ParsedExpression>& expr,
                     std::string_view param) {
  const bool input = IsColumn(*expr, irs::analysis::kInputColumn);
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::PARAMETER ||
      (input && !absl::EqualsIgnoreCase(param, irs::analysis::kInputColumn))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(input
                ? absl::StrCat("column \"", irs::analysis::kInputColumn, "\"")
                : absl::StrCat("\"", expr->ToString(), "\""),
              " is not available in an SQL stage"),
      ERR_HINT("the value is passed as the first argument, so "
               "write lower(); name it with a lambda when it is "
               "not the first argument, as in (lambda x: "
               "nullif(x, 'skip'))"));
  }
  if (IsColumn(*expr, param)) {
    expr = duckdb::make_uniq<duckdb::ColumnRefExpression>(
      duckdb::Identifier{irs::analysis::kInputColumn});
    return true;
  }
  bool used = false;
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](duckdb::unique_ptr<duckdb::ParsedExpression>& child) {
      used = RenameParameter(child, param) || used;
    });
  return used;
}

struct DictionaryHome final : duckdb::ClientContextState {
  explicit DictionaryHome(duckdb::Identifier catalog)
    : catalog{std::move(catalog)} {}

  duckdb::Identifier catalog;
};

const std::string& DictionaryHomeKey() {
  static const std::string kKey{"sdb_dictionary_home"};
  return kKey;
}

void QualifyType(duckdb::ClientContext& context,
                 duckdb::optional_ptr<duckdb::Binder> binder,
                 duckdb::TypeExpression& type) {
  for (auto& child : type.GetChildren()) {
    if (child->GetExpressionClass() == duckdb::ExpressionClass::TYPE) {
      QualifyType(context, binder, child->Cast<duckdb::TypeExpression>());
    }
  }
  duckdb::CatalogEntryRetriever session{context};
  auto& retriever = binder ? binder->EntryRetriever() : session;
  const auto entry = retriever.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::TYPE_ENTRY,
      duckdb::Binder::BindTableName(retriever, type.GetQualifiedName())},
    duckdb::OnEntryNotFound::RETURN_NULL);
  if (!entry || entry->internal) {
    return;
  }
  auto name =
    entry->Cast<duckdb::StandardEntry>().GetQualifiedName(entry->name);
  const auto home =
    context.GetContext().GetRegisteredState().Get<DictionaryHome>(
      DictionaryHomeKey());
  if (entry->ParentCatalog().GetName() ==
        (home ? home->catalog
              : duckdb::DatabaseManager::GetDefaultDatabase(context)) &&
      entry->ParentSchemaPath().size() == 1) {
    name.StripCatalog();
  }
  type.SetQualifiedName(std::move(name));
}

void QualifyTypes(duckdb::ClientContext& context,
                  duckdb::optional_ptr<duckdb::Binder> binder,
                  duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::CAST) {
    QualifyType(context, binder,
                expr.Cast<duckdb::CastExpression>().TargetTypeMutable());
  }
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    expr, [&](duckdb::ParsedExpression& child) {
      QualifyTypes(context, binder, child);
    });
}

duckdb::unique_ptr<duckdb::ParsedExpression> CompileLambda(
  duckdb::ClientContext& context, const duckdb::LambdaExpression& lambda,
  std::string_view subject, std::string_view hint) {
  duckdb::ExpressionBinder::VerifyLambdaSyntax(context,
                                               lambda.GetLambdaSyntaxType());
  std::string error;
  const auto params = lambda.ExtractColumnRefExpressions(error);
  if (!error.empty() || params.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(subject, " takes exactly one parameter"),
                    ERR_HINT(hint));
  }
  const auto param = params.front()
                       .get()
                       .Cast<duckdb::ColumnRefExpression>()
                       .GetColumnName()
                       .GetIdentifierName();
  auto body = lambda.Right().Copy();
  if (!RenameParameter(body, param)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(subject, " \"", lambda.ToString(),
                            "\" does not use its parameter"),
                    ERR_HINT(hint));
  }
  RejectNestedAnalyzers(*body);
  return body;
}

TokenizerValue LambdaStage(duckdb::ClientContext& context,
                           duckdb::optional_ptr<duckdb::Binder> binder,
                           const duckdb::LambdaExpression& source) {
  constexpr std::string_view kSubject = "a lambda stage";
  const auto qualified = source.Copy();
  QualifyTypes(context, binder, *qualified);
  const auto& lambda = qualified->Cast<duckdb::LambdaExpression>();
  const auto body = CompileLambda(
    context, lambda, kSubject,
    "the parameter is the value being analyzed, as in ... | (lambda x: "
    "upper(x))");
  const bool identity = IsColumn(*body, irs::analysis::kInputColumn);
  pg::Options options;
  if (!identity) {
    Put(options, pg::tokenizer_options::kSqlExpression.name,
        duckdb::Value{body->ToString()});
  }
  auto written = lambda.ToString();
  return {
    .definition = written,
    .full_definition = std::move(written),
    .options =
      pg::BuildStage(identity ? pg::tokenizer_options::kKeywordGroup.name
                              : pg::tokenizer_options::kSqlGroup.name,
                     std::move(options), {}, kSubject),
  };
}

TokenizerValue BindTokenizer(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> parent,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed,
  std::string_view operation);

TokenizerValue BindDefinition(duckdb::ClientContext& context,
                              duckdb::optional_ptr<duckdb::Binder> binder,
                              std::string_view definition,
                              std::string_view operation) {
  auto parsed =
    duckdb::Parser::GetBuiltinParser().ParseExpressionList(definition);
  if (parsed.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("\"", definition, "\" is not a ", kTokenizerValueTypeName));
  }
  return BindTokenizer(context, binder, std::move(parsed[0]), operation);
}

TokenizerValue TakeValueFrom(duckdb::ClientContext& context,
                             duckdb::optional_ptr<duckdb::Binder> binder,
                             duckdb::unique_ptr<duckdb::Expression>& expr,
                             std::string_view operation) {
  if (auto* constructed = ConstructedValue(*expr)) {
    auto value = std::move(constructed->value);
    expr = TokenizerConstant(value);
    return value;
  }
  if (auto* list = TokenizerListValue(*expr)) {
    std::vector<TokenizerValue> branches;
    for (auto& branch : list->GetChildrenMutable()) {
      branches.push_back(TakeValueFrom(context, binder, branch, operation));
    }
    auto value = MakeUnion(std::move(branches));
    expr = TokenizerConstant(value);
    return value;
  }
  if (expr->HasParameter() || !expr->IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(operation, ": the ", kTokenizerValueTypeName,
                            " must be a constant"));
  }
  SDB_ASSERT(expr->GetReturnType().InternalType() ==
             duckdb::PhysicalType::VARCHAR);
  const auto value = duckdb::ExpressionExecutor::EvaluateScalar(context, *expr);
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(operation, ": the ", kTokenizerValueTypeName,
                            " must not be NULL"));
  }
  return BindDefinition(context, binder, duckdb::StringValue::Get(value),
                        operation);
}

TokenizerValue TakeValue(duckdb::BindScalarFunctionInput& input,
                         duckdb::idx_t i, std::string_view operation) {
  return TakeValueFrom(input.GetClientContext(),
                       input.HasBinder() ? &input.GetBinder() : nullptr,
                       input.GetArguments()[i], operation);
}

bool CastTokenizerList(duckdb::Vector& source, duckdb::Vector& result,
                       duckdb::idx_t count,
                       duckdb::CastParameters& /*parameters*/) {
  duckdb::UnifiedVectorFormat elements;
  duckdb::ListVector::GetChild(source).ToUnifiedFormat(elements);
  const auto* members =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(elements);
  std::string definition;
  duckdb::UnaryExecutor::Execute<duckdb::list_entry_t, duckdb::string_t>(
    source, result, count, [&](const duckdb::list_entry_t& entry) {
      definition = "[";
      for (duckdb::idx_t k = 0; k < entry.length; ++k) {
        const auto idx = elements.sel->get_index(entry.offset + k);
        absl::StrAppend(&definition, k == 0 ? "" : ", ",
                        elements.validity.RowIsValid(idx)
                          ? members[idx].AsView()
                          : std::string_view{"NULL"});
      }
      definition.push_back(']');
      return duckdb::StringVector::AddString(result, definition);
    });
  return true;
}

duckdb::unique_ptr<duckdb::FunctionData> MakeValue(
  duckdb::BindScalarFunctionInput& input, const pg::OptionGroup& group,
  duckdb::idx_t first, TokenizerValue* base) {
  const auto name = ConstructorName(group);
  const auto operation = absl::StrCat(name, "()");
  const auto flat = ConstructorOptions(group);
  SDB_ASSERT(input.GetArguments().size() == first + flat.size());
  auto given = GatherOptions(input, name, flat, first);
  auto bind = duckdb::make_uniq<TokenizerValueBindData>();
  auto& value = bind->value;
  value.definition =
    Definition(name, base ? base->definition : "", given, false);
  value.full_definition =
    Definition(name, base ? base->full_definition : "", given, true);
  pg::TokenizerOptionsList children;
  if (base) {
    children.emplace_back(std::make_unique<irs::analysis::TokenizerOptions>(
      std::move(base->options)));
  }
  value.options = pg::BuildStage(group.name, ToOptions(std::move(given)),
                                 std::move(children), operation);
  return bind;
}

duckdb::unique_ptr<duckdb::FunctionData> BindConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = FindConstructorGroup(
    input.GetBoundFunction().GetName().GetIdentifierName());
  return MakeValue(input, group, 0, nullptr);
}

duckdb::unique_ptr<duckdb::FunctionData> BindWrapperConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = FindConstructorGroup(
    input.GetBoundFunction().GetName().GetIdentifierName());
  auto base = TakeValue(input, 0, absl::StrCat(ConstructorName(group), "()"));
  return MakeValue(input, group, 1, &base);
}

void AppendStage(pg::TokenizerOptionsList& stages,
                 irs::analysis::TokenizerOptions options) {
  if (auto* pipeline = std::get_if<irs::analysis::PipelineTokenizer::Options>(
        &options.config)) {
    for (auto& child : pipeline->children) {
      irs::analysis::PipelineTokenizer::AppendStage(stages, std::move(child));
    }
    return;
  }
  irs::analysis::PipelineTokenizer::AppendStage(
    stages,
    std::make_unique<irs::analysis::TokenizerOptions>(std::move(options)));
}

duckdb::unique_ptr<duckdb::FunctionData> BindPipe(
  duckdb::BindScalarFunctionInput& input) {
  constexpr std::string_view kOperation = "|";
  auto lhs = TakeValue(input, 0, kOperation);
  auto rhs = TakeValue(input, 1, kOperation);
  pg::TokenizerOptionsList stages;
  AppendStage(stages, std::move(lhs.options));
  AppendStage(stages, std::move(rhs.options));
  absl::StrAppend(&lhs.definition, " | ", rhs.definition);
  absl::StrAppend(&lhs.full_definition, " | ", rhs.full_definition);
  auto bind = duckdb::make_uniq<TokenizerValueBindData>();
  bind->value.definition = std::move(lhs.definition);
  bind->value.full_definition = std::move(lhs.full_definition);
  if (stages.size() == 1) {
    bind->value.options = std::move(*stages.front());
  } else {
    bind->value.options =
      pg::BuildStage(irs::analysis::PipelineTokenizer::type_name(), {},
                     std::move(stages), kOperation);
  }
  return bind;
}

duckdb::unique_ptr<duckdb::FunctionData> BindFilterConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = pg::tokenizer_options::kFilterTokensGroup;
  const auto name = ConstructorName(group);
  auto& context = input.GetClientContext();
  const auto source = input.TryGetConstant(0);
  SDB_ASSERT(source && !source->IsNull());
  const auto parsed = duckdb::Parser::GetBuiltinParser().ParseSingleExpression(
    duckdb::StringValue::Get(*source));
  SDB_ASSERT(parsed->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA);
  QualifyTypes(context, input.HasBinder() ? &input.GetBinder() : nullptr,
               *parsed);
  const auto& lambda = parsed->Cast<duckdb::LambdaExpression>();
  const auto predicate =
    CompileLambda(context, lambda, absl::StrCat(name, "(): the lambda"),
                  "the parameter is the token being tested, as in "
                  "filter_tokens(lambda x: length(x) > 2)")
      ->ToString();
  auto given = GatherOptions(input, name, ConstructorOptions(group), 1);
  const auto written = lambda.ToString();
  const auto unwrapped =
    std::string_view{written}.substr(1, written.size() - 2);
  auto bind = duckdb::make_uniq<TokenizerValueBindData>();
  auto& value = bind->value;
  value.definition = Definition(name, unwrapped, given, false);
  value.full_definition = Definition(name, unwrapped, given, true);
  auto options = ToOptions(std::move(given));
  Put(options, pg::tokenizer_options::kPredicate.name,
      duckdb::Value{predicate});
  value.options = pg::BuildStage(group.name, std::move(options), {},
                                 absl::StrCat(name, "()"));
  return bind;
}

duckdb::LogicalType ApplyValueType(duckdb::ClientContext& context,
                                   const duckdb::LogicalType& value) {
  constexpr std::string_view kOperation = "ts_lexize()";
  if (value.id() == duckdb::LogicalTypeId::GEOMETRY || value.IsJSONType()) {
    return GeoValueType(kOperation, pg::TemplateInput::JsonOrGeometry, value);
  }
  return TextValueType(context, kOperation, value);
}

void ResolveTokenizerLexize(duckdb::ResolveScalarFunctionTypesInput& input) {
  input.GetBoundFunction().GetArguments()[1] =
    ApplyValueType(input.GetClientContext(), input.GetArgumentType(1));
}

duckdb::unique_ptr<duckdb::FunctionData> BindTokenizerLexize(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& fn = input.GetBoundFunction();
  auto value = TakeValue(input, 0, "ts_lexize()");
  const bool binds_sql = irs::analysis::RunsSql(value.options);
  auto pool = BindPool(
    context, fn, irs::analysis::ElementType(fn.GetArguments()[1]),
    value.definition, binds_sql, [&] { return std::move(value.options); });
  return ApplyLexizePool(fn, std::move(pool), binds_sql);
}

duckdb::LogicalType BindTokenLambda(
  duckdb::ClientContext& /*context*/,
  const duckdb::vector<duckdb::LogicalType>& function_child_types,
  duckdb::idx_t parameter_idx,
  duckdb::optional_ptr<duckdb::BindLambdaContext> /*bind_lambda_context*/) {
  if (parameter_idx != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("the lambda of a token filter takes exactly one parameter"));
  }
  return irs::analysis::ResolveTokenType(function_child_types[0]);
}

void ResolveLambdaTokens(duckdb::ResolveScalarFunctionTypesInput& input) {
  auto& fn = input.GetBoundFunction();
  const auto& tokens = input.GetArgumentType(0);
  const auto element = irs::analysis::ElementType(tokens).id();
  if (element != duckdb::LogicalTypeId::VARCHAR &&
      element != duckdb::LogicalTypeId::BLOB &&
      element != duckdb::LogicalTypeId::SQLNULL &&
      element != duckdb::LogicalTypeId::UNKNOWN) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(fn.GetName().GetIdentifierName(), "(): takes text or bytes, not ",
              tokens.ToString()));
  }
  auto list =
    duckdb::LogicalType::LIST(irs::analysis::ResolveTokenType(tokens));
  fn.GetArguments()[0] = list;
  fn.SetReturnType(std::move(list));
}

duckdb::unique_ptr<duckdb::Expression> RewriteLambdaCall(
  duckdb::FunctionBindExpressionInput& input) {
  auto& children = input.children;
  SDB_ASSERT(children.size() == 2);
  const std::string name = input.bound_function.GetName().GetIdentifierName();
  const auto& type = children[1]
                       ->Cast<duckdb::BoundLambdaExpression>()
                       .LambdaExpr()
                       ->GetReturnType();
  if (type != duckdb::LogicalType::BOOLEAN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, "(): the lambda must return BOOLEAN, got ",
                            type.ToString()));
  }
  duckdb::FunctionBinder binder{input.context};
  duckdb::ErrorData error;
  auto filtered = binder.BindScalarFunction(duckdb::Identifier{DEFAULT_SCHEMA},
                                            duckdb::Identifier{"list_filter"},
                                            std::move(children), error);
  if (!filtered) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, "(): ", error.RawMessage()));
  }
  return filtered;
}

void UnrewrittenLambdaCall(duckdb::DataChunk& /*args*/,
                           duckdb::ExpressionState& /*state*/,
                           duckdb::Vector& /*result*/) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("a lambda token filter call was not rewritten"));
}

void AddOptions(duckdb::FunctionSignature& signature,
                std::span<const pg::OptionInfo> options,
                duckdb::FunctionParameterKind optional) {
  for (const auto& info : options) {
    duckdb::Identifier name{info.name};
    if (info.IsRequired()) {
      signature.AddParameter(std::move(name), ParameterType(info));
    } else {
      signature.AddParameter(std::move(name), ParameterType(info),
                             DefaultValue(info), optional);
    }
  }
}

duckdb::ScalarFunction MakeFunction(const pg::OptionGroup& group,
                                    duckdb::LogicalType value_type,
                                    const duckdb::LogicalType& term) {
  duckdb::ScalarFunction fn{
    {},
    duckdb::LogicalType::LIST(term),
    TokenizeValues<0>,
    Bind,
    nullptr,
    InitLocalState,
  };
  fn.SetResolveTypesCallback(ResolveValueType);
  auto& signature = fn.GetSignature();
  signature.AddParameter(duckdb::Identifier{"value"}, std::move(value_type));
  AddOptions(signature, SignatureOptions(group),
             duckdb::FunctionParameterKind::STANDARD);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return fn;
}

duckdb::ScalarFunction ConstructorFunction(
  duckdb::vector<duckdb::LogicalType> arguments,
  duckdb::bind_scalar_function_t bind) {
  duckdb::ScalarFunction fn{
    std::move(arguments),
    TokenizerType(),
    ConstructTokenizer,
    bind,
  };
  fn.SetExtraFunctionInfo(ConstructorInfo());
  return fn;
}

duckdb::ScalarFunction MakeConstructor(
  const pg::OptionGroup& group, duckdb::LogicalType base = TokenizerType()) {
  const bool wrapper = group.kind == pg::TemplateKind::Wrapper;
  auto fn =
    ConstructorFunction({}, wrapper ? BindWrapperConstructor : BindConstructor);
  auto& signature = fn.GetSignature();
  if (wrapper) {
    signature.AddParameter(duckdb::Identifier{"base"}, std::move(base));
    signature.SetTypeScoped();
  }
  AddOptions(signature, ConstructorOptions(group),
             duckdb::FunctionParameterKind::KEYWORD_ONLY);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return fn;
}

duckdb::ScalarFunction MakeFilterConstructor(const pg::OptionGroup& group) {
  auto fn = ConstructorFunction({}, BindFilterConstructor);
  auto& signature = fn.GetSignature();
  signature.AddParameter(duckdb::Identifier{"predicate"},
                         duckdb::FunctionSignature::LambdaSourceType());
  AddOptions(signature, ConstructorOptions(group),
             duckdb::FunctionParameterKind::KEYWORD_ONLY);
  signature.SetTypeScoped();
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return fn;
}

duckdb::ScalarFunction MakePipe(duckdb::LogicalType lhs,
                                duckdb::LogicalType rhs) {
  auto fn = ConstructorFunction({std::move(lhs), std::move(rhs)}, BindPipe);
  fn.GetSignature().SetTypeScoped();
  return fn;
}

duckdb::ScalarFunction MakeLambdaFunction() {
  duckdb::ScalarFunction fn{
    {},
    duckdb::LogicalType::LIST(duckdb::LogicalType::ANY),
    UnrewrittenLambdaCall,
  };
  fn.SetResolveTypesCallback(ResolveLambdaTokens);
  auto& signature = fn.GetSignature();
  signature.AddParameter(duckdb::Identifier{"value"},
                         duckdb::LogicalType::LIST(duckdb::LogicalType::ANY));
  signature.AddParameter(duckdb::Identifier{"predicate"},
                         duckdb::LogicalType::LAMBDA);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  fn.SetBindLambdaCallback(BindTokenLambda);
  fn.SetBindExpressionCallback(RewriteLambdaCall);
  return fn;
}

std::string SuggestionHint(std::span<const std::string_view> known,
                           std::string_view name) {
  const auto closest = pg::FindClosestName(known, name);
  if (!closest.empty()) {
    return absl::StrCat("did you mean \"", closest, "\"?");
  }
  return absl::StrCat("known names: ", absl::StrJoin(known, ", "));
}

[[noreturn]] void ThrowUnknownOption(const pg::OptionGroup& group,
                                     std::string_view option) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG(ConstructorName(group), "(): unknown option \"", option, "\""),
    ERR_HINT(SuggestionHint(group.FlatNames(), option)));
}

[[noreturn]] void ThrowNeedsAnalyzer(std::string_view name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG(name, "() requires a nested analyzer as its first argument"),
    ERR_HINT(name, "(split_text(...), ...)"));
}

[[noreturn]] void ThrowTooManyPositional(std::string_view name, size_t most) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_SYNTAX_ERROR),
    ERR_MSG(name, "() takes at most ", most, " positional arguments"));
}

void ThrowUnmatchedCall(
  duckdb::optional_ptr<duckdb::ClientContext> context,
  const duckdb::BaseFunctionSet& overloads,
  const duckdb::vector<duckdb::LogicalType>& arguments,
  const duckdb::vector<std::pair<duckdb::Identifier, duckdb::LogicalType>>&
    named_arguments) {
  const auto& set = irs::utils::downCast<duckdb::ScalarFunctionSet>(overloads);
  const auto& group = FindConstructorGroup(set.name.GetIdentifierName());
  const auto name = ConstructorName(group);
  const auto flat = group.FlatOptions();
  for (const auto& [argument, type] : named_arguments) {
    const auto option = absl::AsciiStrToLower(argument.GetIdentifierName());
    const bool parameter =
      absl::c_find(flat, option) != flat.end() ||
      absl::c_any_of(set.functions, [&](const auto& function) {
        return function->GetSignature()
          .GetParameterIndexByName(argument)
          .IsValid();
      });
    if (!parameter) {
      ThrowUnknownOption(group, option);
    }
  }
  duckdb::idx_t most = 0;
  for (const auto& function : set.functions) {
    most =
      std::max(most, function->GetSignature().GetPositionalParameterCount());
  }
  if (arguments.size() > most) {
    ThrowTooManyPositional(name, most);
  }
  const bool wrapper = group.kind == pg::TemplateKind::Wrapper;
  if (wrapper && arguments.empty()) {
    ThrowNeedsAnalyzer(name);
  }
  for (const auto& [argument, type] : named_arguments) {
    const auto info =
      absl::c_find(flat, absl::AsciiStrToLower(argument.GetIdentifierName()));
    if (info == flat.end()) {
      continue;
    }
    if (info->type == pg::OptionInfo::Type::Lambda) {
      if (!IsLambdaSourceType(type)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG(name, "(): option \"", info->name, "\" must be a lambda"),
          ERR_HINT(name, "(lambda x: length(x) > 2)"));
      }
      continue;
    }
    const auto expected = ParameterType(*info);
    if (duckdb::FunctionBinder::ImplicitCastCost(context, type, expected) < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG(name, "(): option \"", info->name, "\" takes ",
                info->type == pg::OptionInfo::Type::StringList
                  ? "VARCHAR or VARCHAR[]"
                  : expected.ToString(),
                ", not ", duckdb::LogicalType::NormalizeType(type).ToString()));
    }
  }
  const auto options = ConstructorOptions(group);
  const auto required = static_cast<size_t>(absl::c_count_if(
    options, [](const pg::OptionInfo& info) { return info.IsRequired(); }));
  const size_t positional = arguments.size() - (wrapper ? 1 : 0);
  for (auto i = std::min(positional, required); i < required; ++i) {
    if (absl::c_none_of(named_arguments, [&](const auto& argument) {
          return absl::EqualsIgnoreCase(argument.first.GetIdentifierName(),
                                        options[i].name);
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG(name, "(): required option \"", options[i].name,
                              "\" not given"));
    }
  }
}

bool IsSqlStage(const duckdb::ParsedExpression& expr) {
  const auto* fn = AsCall(expr);
  if (!fn) {
    return false;
  }
  if (!IsPlainCall(*fn)) {
    return true;
  }
  const auto name = LowerName(*fn);
  if (name == pg::tokenizer_options::kPipelineGroup.name) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("pipeline() is not available in the expression form"),
      ERR_HINT("chain the stages with |: a | b"));
  }
  if (name == pg::tokenizer_options::kUnionGroup.name) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("union() is not available in the expression form"),
                    ERR_HINT("write the branches as a list: [a, b]"));
  }
  return name != kListValue && !FindTemplate(name);
}

bool FunctionExists(duckdb::ClientContext& context,
                    const duckdb::Identifier& name) {
  const duckdb::EntryLookupInfo lookup{
    duckdb::CatalogType::SCALAR_FUNCTION_ENTRY, duckdb::QualifiedName{name}};
  return duckdb::CatalogEntryRetriever{context}.GetEntry(
    duckdb::AclMode::NoRights, lookup, duckdb::OnEntryNotFound::RETURN_NULL);
}

bool DictionaryExists(duckdb::ClientContext& context,
                      const duckdb::Identifier& name) {
  return duckdb::CatalogEntryRetriever{context}.GetEntry(
    duckdb::AclMode::NoRights,
    duckdb::EntryLookupInfo{
      duckdb::CatalogType::TOKENIZER_ENTRY,
      duckdb::QualifiedName{duckdb::Identifier{}, duckdb::Identifier{}, name}},
    duckdb::OnEntryNotFound::RETURN_NULL);
}

[[noreturn]] void ThrowUnknownStage(duckdb::ClientContext& context,
                                    const duckdb::FunctionExpression& fn) {
  const auto spelled = fn.GetQualifiedName().Name().GetIdentifierName();
  if (DictionaryExists(context, fn.FunctionName())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("text search dictionary \"", spelled, "\" takes no arguments"),
      ERR_HINT("use it as a stage by name: ", spelled));
  }
  std::vector<std::string_view> templates;
  for (const auto& group : pg::tokenizer_options::kTokenizerSubgroups) {
    if (IsUserTemplate(group)) {
      templates.push_back(ConstructorName(group));
    }
  }
  const auto closest = pg::FindClosestName(templates, LowerName(fn));
  if (closest.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unknown stage \"", spelled, "\""));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("unknown stage \"", spelled, "\""),
                  ERR_HINT("did you mean \"", closest, "\"?"));
}

TokenizerValue SqlCallStage(duckdb::ClientContext& context,
                            duckdb::optional_ptr<duckdb::Binder> binder,
                            const duckdb::FunctionExpression& fn) {
  duckdb::unique_ptr<duckdb::ParsedExpression> call = fn.Copy();
  QualifyTypes(context, binder, *call);
  RenameParameter(call, {});
  RejectNestedAnalyzers(fn);
  if (IsPlainCall(fn) && (DictionaryExists(context, fn.FunctionName()) ||
                          !FunctionExists(context, fn.FunctionName()))) {
    ThrowUnknownStage(context, fn);
  }
  auto& args = call->Cast<duckdb::FunctionExpression>().GetArgumentsMutable();
  args.insert(
    args.begin(),
    duckdb::FunctionArgument{duckdb::make_uniq<duckdb::ColumnRefExpression>(
      duckdb::Identifier{irs::analysis::kInputColumn})});
  const auto expression = call->ToString();
  pg::Options options;
  Put(options, pg::tokenizer_options::kSqlExpression.name,
      duckdb::Value{expression});
  auto definition = absl::StrCat("(lambda ", irs::analysis::kInputColumn, ": ",
                                 expression, ")");
  return {.definition = definition,
          .full_definition = std::move(definition),
          .options = pg::BuildStage(pg::tokenizer_options::kSqlGroup.name,
                                    std::move(options), {}, "an SQL stage")};
}

bool IsStage(const duckdb::ParsedExpression& expr) {
  return IsPipe(expr) || AsCall(expr) ||
         expr.GetExpressionClass() == duckdb::ExpressionClass::LAMBDA ||
         expr.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF;
}

void PrepareStage(duckdb::unique_ptr<duckdb::ParsedExpression>& expr) {
  if (!IsStage(*expr)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("\"", expr->ToString(), "\" is not a stage"),
      ERR_HINT("a stage is a template call, an SQL function call taking the "
               "value as its first argument, a lambda, a list of stages or a "
               "dictionary name; wrap anything else in a lambda, as in "
               "(lambda x: x || '!')"));
  }
  if (AsListLiteral(*expr)) {
    auto& args = expr->Cast<duckdb::FunctionExpression>().GetArgumentsMutable();
    if (args.empty() ||
        !absl::c_all_of(args, [](const duckdb::FunctionArgument& arg) {
          return !arg.HasName() && IsStage(arg.GetExpression());
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("a list stage must hold analyzers: "
                              "[split_text(...), generate_ngrams(...)]"));
    }
    for (auto& arg : args) {
      PrepareStage(arg.GetExpressionMutable());
    }
    return;
  }
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA ||
      IsSqlStage(*expr)) {
    expr = duckdb::make_uniq<duckdb::CastExpression>(
      TokenizerType(), duckdb::ConstantExpression::String(expr->ToString()));
  }
}

void PrepareStages(duckdb::FunctionExpression& function) {
  auto& args = function.GetArgumentsMutable();
  if (IsPipe(function)) {
    for (auto& arg : args) {
      PrepareStage(arg.GetExpressionMutable());
    }
    return;
  }
  const auto* group = AsTemplateCall(function);
  if (!group || group->kind != pg::TemplateKind::Wrapper) {
    return;
  }
  const auto base = absl::c_find_if(
    args, [](const duckdb::FunctionArgument& arg) { return !arg.HasName(); });
  if (base == args.end() || !IsStage(base->GetExpression())) {
    ThrowNeedsAnalyzer(ConstructorName(*group));
  }
  PrepareStage(base->GetExpressionMutable());
}

std::string Spelled(const duckdb::ColumnRefExpression& ref) {
  return absl::StrJoin(ref.ColumnNames(), ".",
                       [](std::string* out, const duckdb::Identifier& id) {
                         absl::StrAppend(out, id.GetIdentifierName());
                       });
}

void CheckOptionValue(std::string_view name,
                      const duckdb::ParsedExpression& value) {
  if (value.GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
    const auto spelled = Spelled(value.Cast<duckdb::ColumnRefExpression>());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG(name, "(): argument \"", spelled, "\" is not a constant"),
      ERR_HINT("quote string values: '", spelled, "'"));
  }
  const auto* list = AsListLiteral(value);
  if (IsPipe(value) || AsTemplateCall(value) ||
      value.GetExpressionClass() == duckdb::ExpressionClass::LAMBDA ||
      (list && !list->GetArguments().empty() &&
       absl::c_all_of(list->GetArguments(),
                      [](const duckdb::FunctionArgument& arg) {
                        return IsStage(arg.GetExpression());
                      }))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(name, "() does not take an analyzer argument"),
                    ERR_HINT("chain analyzers with |: ... | ", name, "(...)"));
  }
}

void PrepareTemplateCall(duckdb::FunctionExpression& function) {
  const auto* group = AsTemplateCall(function);
  if (!group || group->kind == pg::TemplateKind::Composite) {
    return;
  }
  const auto name = ConstructorName(*group);
  const auto flat = group->FlatOptions();
  std::vector<std::string_view> given;
  const auto give = [&](std::string_view option) {
    if (absl::c_linear_search(given, option)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(name, "(): option \"", option, "\" given more than once"));
    }
    given.push_back(option);
  };
  bool base = group->kind == pg::TemplateKind::Wrapper;
  size_t position = 0;
  for (auto& arg : function.GetArgumentsMutable()) {
    const auto& value = arg.GetExpression();
    const bool lambda =
      value.GetExpressionClass() == duckdb::ExpressionClass::LAMBDA;
    if (arg.HasName()) {
      const auto option =
        absl::AsciiStrToLower(arg.GetName().GetIdentifierName());
      const auto info = absl::c_find(flat, option);
      if (info == flat.end()) {
        ThrowUnknownOption(*group, option);
      }
      give(info->name);
      if (!lambda || info->type != pg::OptionInfo::Type::Lambda) {
        CheckOptionValue(name, value);
      }
      continue;
    }
    if (base) {
      base = false;
      continue;
    }
    if (position < flat.size() &&
        flat[position].type == pg::OptionInfo::Type::Lambda) {
      ++position;
      if (lambda) {
        give(flat[position - 1].name);
        continue;
      }
    }
    if (position == flat.size()) {
      ThrowTooManyPositional(name, flat.size());
    }
    give(flat[position].name);
    CheckOptionValue(name, value);
    if (!flat[position].IsRequired()) {
      arg = duckdb::FunctionArgument{duckdb::Identifier{flat[position].name},
                                     std::move(arg.GetExpressionMutable())};
    }
    ++position;
  }
}

class DictionaryBinder final : public duckdb::ConstantBinder {
 public:
  DictionaryBinder(duckdb::Binder& binder, duckdb::ClientContext& context,
                   std::string_view operation)
    : duckdb::ConstantBinder{binder, context, std::string{operation}},
      _operation{operation} {}

 protected:
  duckdb::BindResult BindExpression(
    duckdb::unique_ptr<duckdb::ParsedExpression>& expr, duckdb::idx_t depth,
    bool root_expression) final {
    if (expr->GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
      auto& function = expr->Cast<duckdb::FunctionExpression>();
      PrepareStages(function);
      PrepareTemplateCall(function);
    }
    if (expr->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return duckdb::ConstantBinder::BindExpression(expr, depth,
                                                    root_expression);
    }
    const auto& ref = expr->Cast<duckdb::ColumnRefExpression>();
    const auto& names = ref.ColumnNames();
    const auto spelled = Spelled(ref);
    if (names.size() > 2) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("invalid text search dictionary reference \"", spelled, "\""));
    }
    const duckdb::EntryLookupInfo lookup{
      duckdb::CatalogType::TOKENIZER_ENTRY,
      duckdb::QualifiedName{duckdb::Identifier{},
                            names.size() == 2 ? names[0] : duckdb::Identifier{},
                            names.back()}};
    const auto entry = binder.EntryRetriever().GetEntry(
      duckdb::AclMode::NoRights, lookup, duckdb::OnEntryNotFound::RETURN_NULL);
    if (!entry) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("text search dictionary \"", spelled, "\" does not exist"));
    }
    if (entry->ParentCatalog().GetName() !=
        duckdb::DatabaseManager::GetDefaultDatabase(context)) {
      catalog::ThrowCrossDatabaseReference(context, *entry);
    }
    auto stored = duckdb::Binder::CreateBinder(context, &binder);
    stored->acting.privileges = &duckdb::RoleAccess::System();
    auto bind = duckdb::make_uniq<TokenizerValueBindData>();
    bind->value = BindDefinition(
      context, stored.get(),
      entry->Cast<catalog::TokenizerCatalogEntry>().Definition(), _operation);
    duckdb::BoundScalarFunction constructor{ConstructorFunction({}, nullptr)};
    constructor.SetName(entry->name);
    return duckdb::BindResult{
      duckdb::make_uniq<duckdb::BoundFunctionExpression>(
        std::move(constructor),
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>{},
        std::move(bind))};
  }

 private:
  std::string_view _operation;
};

TokenizerValue BindTokenizer(
  duckdb::ClientContext& context, duckdb::optional_ptr<duckdb::Binder> parent,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed,
  std::string_view operation) {
  if (parsed->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA) {
    return LambdaStage(context, parent,
                       parsed->Cast<duckdb::LambdaExpression>());
  }
  if (IsSqlStage(*parsed)) {
    return SqlCallStage(context, parent,
                        parsed->Cast<duckdb::FunctionExpression>());
  }
  PrepareStage(parsed);
  auto binder = duckdb::Binder::CreateBinder(context, parent);
  DictionaryBinder dictionary_binder{*binder, context, operation};
  auto bound = dictionary_binder.Bind(parsed);
  SDB_ASSERT(IsTokenizerType(bound->GetReturnType()) ||
             IsTokenizerList(bound->GetReturnType()));
  return TakeValueFrom(context, binder.get(), bound, operation);
}

}  // namespace

const duckdb::LogicalType& TokenizerType() {
  static const auto kType =
    duckdb::LogicalType{duckdb::LogicalType::VARCHAR}.WithAlias(
      std::string{kTokenizerValueTypeName});
  return kType;
}

CompiledTokenizer CompileTokenizerDefinition(
  duckdb::ClientContext& context, const duckdb::Identifier& catalog,
  std::string_view definition,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed) {
  if (!parsed) {
    parsed =
      duckdb::Parser::GetBuiltinParser().ParseSingleExpression(definition);
  }
  context.GetContext().GetRegisteredState().Insert(
    DictionaryHomeKey(), duckdb::make_shared_ptr<DictionaryHome>(catalog));
  absl::Cleanup forget = [&] {
    context.GetContext().GetRegisteredState().Remove(DictionaryHomeKey());
  };
  auto value = BindTokenizer(context, nullptr, std::move(parsed),
                             "CREATE TEXT SEARCH DICTIONARY");
  return {.options = std::move(value.options),
          .definition = std::move(value.full_definition)};
}

irs::analysis::BoundTokenizerOptions BindOptions(
  duckdb::ClientContext& context, irs::analysis::TokenizerOptions options,
  const duckdb::LogicalType& input,
  duckdb::optional_ptr<const duckdb::SchemaCatalogEntry> schema) {
  irs::analysis::BindContext bind_ctx{
    .client = context,
    .row_alone = ComputedFromRowAlone,
    .schema = schema,
  };
  return irs::analysis::BindConfig(std::move(options), input, bind_ctx);
}

duckdb::shared_ptr<irs::analysis::TokenizerPool> BindDictionaryForCall(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::TokenizerCatalogEntry& dictionary,
  const duckdb::LogicalType& input) {
  if (irs::analysis::RunsSql(dictionary.Config())) {
    fn.SetFallible();
  }
  return dictionary.Bind(context, input);
}

duckdb::unique_ptr<duckdb::FunctionData> BindDictionaryLexize(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::TokenizerCatalogEntry& dictionary) {
  return ApplyLexizePool(
    fn,
    BindDictionaryForCall(context, fn, dictionary,
                          irs::analysis::ElementType(fn.GetArguments()[1])),
    true);
}

duckdb::unique_ptr<duckdb::FunctionData> DeserializeLexize(
  duckdb::Deserializer& deserializer, duckdb::BoundScalarFunction& fn) {
  const auto needs_context =
    deserializer.ReadProperty<bool>(100, "needs_context");
  auto bound =
    catalog::persistence::Unpack<irs::analysis::BoundTokenizerOptions>(
      "the tokenizer of", fn.GetName().GetIdentifierName(),
      deserializer.ReadProperty<std::string>(101, "tokenizer"));
  if (irs::analysis::RunsSql(bound)) {
    fn.SetFallible();
  }
  auto& db = duckdb::DatabaseInstance::GetDatabase(
    deserializer.Get<duckdb::ClientContext&>());
  return ApplyLexizePool(fn, catalog::PoolOf(db, std::move(bound)),
                         needs_context);
}

duckdb::ScalarFunction MakeTokenizerLexize(duckdb::LogicalType tokenizer) {
  duckdb::ScalarFunction fn{
    {std::move(tokenizer), duckdb::LogicalType::ANY},
    duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR),
    TokenizeValues<1>,
    BindTokenizerLexize,
    nullptr,
    InitLocalState,
  };
  fn.SetResolveTypesCallback(ResolveTokenizerLexize);
  fn.SetDeserializeCallback(DeserializeLexize);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  fn.GetSignature().SetTypeScoped();
  return fn;
}

void RegisterTokenizerFunctions(duckdb::ExtensionLoader& loader) {
  loader.RegisterType(std::string{kTokenizerValueTypeName}, TokenizerType());
  const auto lambda = duckdb::FunctionSignature::LambdaSourceType();
  for (const auto& type : {TokenizerType(), lambda}) {
    loader.RegisterCastFunction(duckdb::LogicalType::LIST(type),
                                TokenizerType(),
                                duckdb::BoundCastInfo{CastTokenizerList}, 1);
    loader.RegisterCastFunction(
      type, duckdb::LogicalType::VARCHAR,
      duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, -1);
  }
  loader.RegisterCastFunction(
    lambda, TokenizerType(),
    duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, 1);
  loader.RegisterCombineTypesRule(duckdb::CombineTypesRule{
    .matches =
      [](const duckdb::LogicalType& left, const duckdb::LogicalType& right) {
        const auto is_stage = [](const duckdb::LogicalType& type) {
          return IsTokenizerType(type) || IsLambdaSourceType(type) ||
                 IsTokenizerList(type);
        };
        return is_stage(left) && is_stage(right) && left != right;
      },
    .function =
      [](duckdb::LogicalTypeResolver&, const duckdb::LogicalType&,
         const duckdb::LogicalType&, duckdb::LogicalType& result) {
        result = TokenizerType();
        return true;
      }});
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{"|"}};
    set.AddFunction(MakePipe(TokenizerType(), TokenizerType()));
    set.AddFunction(MakePipe(lambda, lambda));
    loader.RegisterFunction(std::move(set));
  }
  {
    const auto& keyword = pg::tokenizer_options::kKeywordGroup;
    duckdb::ScalarFunctionSet set{duckdb::Identifier{keyword.name}};
    set.AddFunction(MakeConstructor(keyword));
    set.no_match_error = ThrowUnmatchedCall;
    loader.RegisterFunction(std::move(set));
  }
  for (const auto& group : pg::tokenizer_options::kTokenizerSubgroups) {
    if (group.function.empty()) {
      continue;
    }
    duckdb::ScalarFunctionSet set{duckdb::Identifier{group.function}};
    switch (group.input) {
      case pg::TemplateInput::JsonOrGeometry:
        set.AddFunction(MakeFunction(group, duckdb::LogicalType::ANY,
                                     duckdb::LogicalType::BLOB));
        break;
      case pg::TemplateInput::Json:
        set.AddFunction(MakeFunction(group, duckdb::LogicalType::JSON(),
                                     duckdb::LogicalType::BLOB));
        break;
      case pg::TemplateInput::Text:
        if (TakesLambda(group)) {
          set.AddFunction(MakeLambdaFunction());
        }
        set.AddFunction(MakeFunction(group, duckdb::LogicalType::ANY,
                                     duckdb::LogicalType::VARCHAR));
        break;
    }
    set.AddFunction(MakeConstructor(group));
    if (group.kind == pg::TemplateKind::Wrapper) {
      set.AddFunction(MakeConstructor(group, lambda));
    }
    if (TakesLambda(group)) {
      set.AddFunction(MakeFilterConstructor(group));
    }
    set.no_match_error = ThrowUnmatchedCall;
    loader.RegisterFunction(std::move(set));
  }
}

}  // namespace sdb::connector
