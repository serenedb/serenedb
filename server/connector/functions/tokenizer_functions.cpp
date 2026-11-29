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
#include <absl/functional/function_ref.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/common/vector_operations/unary_executor.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/function_set.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/lambda_expression.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_binder/constant_binder.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/tokenizer_pool.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "catalog/entry/tokenizer.h"
#include "connector/common.h"
#include "connector/functions/list_token_sink.hpp"
#include "connector/geo_validate.h"
#include "connector/index_expression.hpp"
#include "pg/connection_context.h"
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

const pg::OptionGroup& FindGroup(std::string_view function) {
  for (const auto& group : pg::tokenizer_options::kTokenizerSubgroups) {
    if (group.function == function) {
      return group;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("no tokenizer function named \"", function, "\""));
}

void Put(pg::Options& options, std::string_view key, duckdb::Value value) {
  options.try_emplace(key, std::make_unique<duckdb::Value>(std::move(value)));
}

struct TokenizerFunctionBindData final : public duckdb::FunctionData {
  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool;

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto copy = duckdb::make_uniq<TokenizerFunctionBindData>();
    copy->pool = pool;
    return copy;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return pool == other.Cast<TokenizerFunctionBindData>().pool;
  }
};

struct PoolDeleter {
  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool;

  void operator()(irs::analysis::Tokenizer* analyzer) const {
    irs::analysis::TokenizerPool::Release(
      pool, irs::analysis::Tokenizer::ptr{analyzer});
  }
};

using PooledTokenizer = std::unique_ptr<irs::analysis::Tokenizer, PoolDeleter>;

struct TokenizerFunctionLocalState final : public duckdb::FunctionLocalState {
  PooledTokenizer wrapper;
  irs::TokenSink writer;
  std::vector<duckdb::string_t> tokens;
};

duckdb::unique_ptr<duckdb::FunctionLocalState> InitLocalState(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData* bind_data) {
  auto& data = bind_data->Cast<TokenizerFunctionBindData>();
  auto analyzer = data.pool->Acquire();
  if (!analyzer) {
    analyzer = irs::analysis::CreateTokenizer(
      data.pool->Config(),
      irs::DuckDBEngine::Instance().instance().GetSharedObjectCache());
  }
  auto local = duckdb::make_uniq<TokenizerFunctionLocalState>();
  local->wrapper = PooledTokenizer{analyzer.release(), PoolDeleter{data.pool}};
  if (state.HasContext()) {
    local->wrapper->Bind(state.GetContext());
  }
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

duckdb::LogicalTypeId TokenType(const duckdb::LogicalType& tokens) {
  switch (tokens.id()) {
    case duckdb::LogicalTypeId::LIST:
      return duckdb::ListType::GetChildType(tokens).id();
    case duckdb::LogicalTypeId::ARRAY:
      return duckdb::ArrayType::GetChildType(tokens).id();
    default:
      return tokens.id();
  }
}

bool IsTokenizerType(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::VARCHAR && type.HasAlias() &&
         type.GetAlias() == kTokenizerValueTypeName;
}

duckdb::LogicalType TextValueType(duckdb::ClientContext& context,
                                  std::string_view operation,
                                  const duckdb::LogicalType& value) {
  if (IsTokenizerType(value)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG(operation, ": takes text or bytes, not a ",
                            kTokenizerValueTypeName));
  }
  switch (value.id()) {
    case duckdb::LogicalTypeId::BLOB:
      return duckdb::LogicalType::BLOB;
    case duckdb::LogicalTypeId::VARCHAR:
    case duckdb::LogicalTypeId::STRING_LITERAL:
    case duckdb::LogicalTypeId::SQLNULL:
      return duckdb::LogicalType::VARCHAR;
    case duckdb::LogicalTypeId::LIST:
    case duckdb::LogicalTypeId::ARRAY:
      switch (TokenType(value)) {
        case duckdb::LogicalTypeId::BLOB:
          return duckdb::LogicalType::LIST(duckdb::LogicalType::BLOB);
        case duckdb::LogicalTypeId::VARCHAR:
        case duckdb::LogicalTypeId::STRING_LITERAL:
        case duckdb::LogicalTypeId::SQLNULL:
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
                                 const duckdb::LogicalType& value) {
  if (value.id() == duckdb::LogicalTypeId::GEOMETRY) {
    ValidateGeometryCRS84(value, operation);
    return value;
  }
  return duckdb::LogicalType::JSON();
}

struct GivenOption {
  std::string_view name;
  duckdb::Value value;
};

std::vector<GivenOption> GatherOptions(
  duckdb::ClientContext& context, std::string_view name,
  std::span<const pg::OptionInfo> flat,
  std::span<const duckdb::unique_ptr<duckdb::Expression>> args) {
  std::vector<GivenOption> given;
  for (size_t i = 0; i < flat.size(); ++i) {
    auto& arg = *args[i];
    if (arg.HasParameter() || !arg.IsFoldable()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(name, "(): option \"", flat[i].name, "\" must be a constant"));
    }
    auto value = duckdb::ExpressionExecutor::EvaluateScalar(context, arg);
    if (value.type().id() == duckdb::LogicalTypeId::UNION && !value.IsNull()) {
      value = duckdb::UnionValue::GetValue(value);
    }
    if (value.IsNull()) {
      continue;
    }
    if (!flat[i].IsRequired() && value == DefaultValue(flat[i])) {
      continue;
    }
    given.push_back({flat[i].name, std::move(value)});
  }
  return given;
}

std::string Definition(std::string_view name, std::string_view first,
                       std::span<const GivenOption> given) {
  auto definition = absl::StrCat(name, "(", first);
  for (const auto& [option, value] : given) {
    absl::StrAppend(&definition, definition.back() == '(' ? "" : ", ", option,
                    " := ", value.ToSQLString());
  }
  definition.push_back(')');
  return definition;
}

pg::Options ToOptions(std::vector<GivenOption> given) {
  pg::Options options;
  for (auto& [name, value] : given) {
    Put(options, name, std::move(value));
  }
  return options;
}

bool BindsSql(const irs::analysis::TokenizerOptions& config) {
  return std::visit(
    []<typename Options>(const Options& options) {
      if constexpr (std::is_same_v<Options,
                                   irs::analysis::SqlTokenizer::Options>) {
        return true;
      } else if constexpr (std::is_same_v<
                             Options,
                             irs::analysis::FilterTokensTokenizer::Options>) {
        return !options.predicate.empty();
      } else if constexpr (requires { options.children; }) {
        return absl::c_any_of(options.children, [](const auto& child) {
          return child && BindsSql(*child);
        });
      } else if constexpr (requires { options.base_analyzer; }) {
        return options.base_analyzer && BindsSql(*options.base_analyzer);
      } else {
        return false;
      }
    },
    config.config);
}

std::string PoolKey(std::string_view definition,
                    const duckdb::LogicalType& input) {
  return absl::StrCat(definition, std::string_view{"\0", 1},
                      static_cast<uint32_t>(input.id()),
                      input.IsJSONType() ? "j" : "");
}

std::shared_ptr<const irs::analysis::BoundTokenizerOptions> BindOptions(
  duckdb::ClientContext& context, irs::analysis::TokenizerOptions options,
  const duckdb::LogicalType& input) {
  irs::analysis::BindContext bind_ctx{
    .client = context,
    .row_alone = connector::ComputedFromRowAlone,
  };
  return std::make_shared<const irs::analysis::BoundTokenizerOptions>(
    irs::analysis::BindConfig(std::move(options), input, bind_ctx));
}

template<duckdb::idx_t ValueArg>
duckdb::unique_ptr<duckdb::FunctionData> BindApply(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  std::string_view definition, bool binds_sql,
  absl::FunctionRef<irs::analysis::TokenizerOptions()> options,
  bool token_lists) {
  const auto& value_type = fn.GetArguments()[ValueArg];
  const bool list_input = value_type.id() == duckdb::LogicalTypeId::LIST;
  const auto& input =
    list_input ? duckdb::ListType::GetChildType(value_type) : value_type;
  auto& db = duckdb::DatabaseInstance::GetDatabase(context);

  duckdb::shared_ptr<irs::analysis::TokenizerPool> pool;
  bool built = true;
  if (binds_sql) {
    pool = duckdb::make_shared_ptr<irs::analysis::TokenizerPool>(
      db, std::string{}, BindOptions(context, options(), input));
  } else {
    built = false;
    pool =
      irs::analysis::TokenizerPool::Get(db, PoolKey(definition, input), [&] {
        built = true;
        return BindOptions(context, options(), input);
      });
  }
  if (built) {
    auto probe =
      irs::analysis::CreateTokenizer(pool->Config(), db.GetSharedObjectCache());
    SDB_ASSERT(probe);
    probe->Bind(context);
    irs::analysis::TokenizerPool::Release(pool, std::move(probe));
  }

  fn.SetReturnType(
    duckdb::LogicalType::LIST(duckdb::LogicalType{pool->Config().terms}));
  if (!list_input) {
    fn.SetFunctionCallback(TokenizeValues<ValueArg>);
  } else if (token_lists) {
    fn.SetFunctionCallback(TokenizeTokenLists<ValueArg>);
  } else {
    fn.SetFunctionCallback(TokenizeLists<ValueArg>);
  }

  auto bind = duckdb::make_uniq<TokenizerFunctionBindData>();
  bind->pool = std::move(pool);
  return bind;
}

duckdb::unique_ptr<duckdb::FunctionData> Bind(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& fn = input.GetBoundFunction();
  const std::string name = fn.GetName().GetIdentifierName();
  const auto& group = FindGroup(name);
  const auto flat = SignatureOptions(group);
  auto& args = input.GetArguments();
  SDB_ASSERT(args.size() == flat.size() + 1);
  auto& value_type = fn.GetArguments()[0];
  if (value_type.id() == duckdb::LogicalTypeId::ANY) {
    const auto& value = args[0]->GetReturnType();
    const auto operation = absl::StrCat(name, "()");
    value_type = group.input == pg::TemplateInput::Text
                   ? TextValueType(context, operation, value)
                   : GeoValueType(operation, value);
  }
  const bool wrapper = group.kind == pg::TemplateKind::Wrapper;
  auto given = GatherOptions(context, name, flat, std::span{args}.subspan(1));
  const auto definition = Definition(
    name,
    wrapper ? absl::StrCat(pg::tokenizer_options::kKeywordGroup.name, "()")
            : std::string{},
    given);
  return BindApply<0>(
    context, fn, definition, false,
    [&] {
      const auto operation = absl::StrCat(name, "()");
      pg::TokenizerOptionsList children;
      if (wrapper) {
        children.emplace_back(
          std::make_unique<irs::analysis::TokenizerOptions>(pg::BuildStage(
            pg::tokenizer_options::kKeywordGroup.name, {}, {}, operation)));
      }
      return pg::BuildStage(group.name, ToOptions(std::move(given)),
                            std::move(children), operation);
    },
    wrapper);
}

struct TokenizerValue {
  std::string definition;
  irs::analysis::TokenizerOptions options;
};

struct TokenizerValueBindData final : public duckdb::FunctionData {
  TokenizerValue value;

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto copy = duckdb::make_uniq<TokenizerValueBindData>();
    copy->value = {.definition = value.definition,
                   .options = irs::analysis::Clone(value.options)};
    return copy;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return value.definition ==
           other.Cast<TokenizerValueBindData>().value.definition;
  }
};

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

std::string_view ConstructorName(const pg::OptionGroup& group) {
  return group.function.empty() ? group.name : group.function;
}

const pg::OptionGroup& FindConstructorGroup(std::string_view name) {
  for (const auto& group : pg::tokenizer_options::kTokenizerSubgroups) {
    if (ConstructorName(group) == name) {
      return group;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("no tokenizer constructor named \"", name, "\""));
}

std::vector<pg::OptionInfo> ConstructorOptions(const pg::OptionGroup& group) {
  auto options = SignatureOptions(group);
  absl::c_stable_partition(
    options, [](const pg::OptionInfo& info) { return info.IsRequired(); });
  return options;
}

duckdb::unique_ptr<duckdb::Expression> TokenizerPlaceholder() {
  return duckdb::make_uniq<duckdb::BoundConstantExpression>(
    duckdb::Value{std::string{}}.WithType(TokenizerType()));
}

bool IsTokenizerList(const duckdb::LogicalType& type) {
  return type.id() == duckdb::LogicalTypeId::LIST &&
         IsTokenizerType(duckdb::ListType::GetChildType(type));
}

TokenizerValueBindData* ConstructedValue(duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& call = expr.Cast<duckdb::BoundFunctionExpression>();
  const auto callback = call.Function().GetFunctionCallback();
  const auto* function = callback.target<decltype(&ConstructTokenizer)>();
  if (!function || *function != ConstructTokenizer) {
    return nullptr;
  }
  return &call.BindInfo()->Cast<TokenizerValueBindData>();
}

TokenizerValue TakeValueFrom(duckdb::ClientContext& context,
                             duckdb::unique_ptr<duckdb::Expression>& expr,
                             std::string_view operation);

TokenizerValue MakeUnion(std::vector<TokenizerValue> branches) {
  constexpr std::string_view kOperation = "[...]";
  if (branches.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("a union of tokenizers needs at least one "
                            "branch: [split_text(), generate_ngrams()]"));
  }
  TokenizerValue value;
  value.definition = "[";
  pg::TokenizerOptionsList children;
  for (auto& branch : branches) {
    absl::StrAppend(&value.definition, value.definition.size() == 1 ? "" : ", ",
                    branch.definition);
    children.push_back(std::make_unique<irs::analysis::TokenizerOptions>(
      std::move(branch.options)));
  }
  value.definition.push_back(']');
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

constexpr std::string_view kInput = "input";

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
  const bool input = IsColumn(*expr, kInput);
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::PARAMETER ||
      (input && !absl::EqualsIgnoreCase(param, kInput))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(input ? absl::StrCat("column \"", kInput, "\"")
                                  : absl::StrCat("\"", expr->ToString(), "\""),
                            " is not available in an SQL stage"),
                    ERR_HINT("the lambda sees only its parameter, as in "
                             "(lambda x: nullif(x, 'skip'))"));
  }
  if (IsColumn(*expr, param)) {
    expr = duckdb::make_uniq<duckdb::ColumnRefExpression>(
      duckdb::Identifier{kInput});
    return true;
  }
  bool used = false;
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](duckdb::unique_ptr<duckdb::ParsedExpression>& child) {
      used = RenameParameter(child, param) || used;
    });
  return used;
}

std::string CompileLambda(duckdb::ClientContext& context,
                          const duckdb::LambdaExpression& lambda,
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
  return body->ToString();
}

TokenizerValue LambdaStage(duckdb::ClientContext& context,
                           const duckdb::LambdaExpression& lambda) {
  constexpr std::string_view kSubject = "a lambda stage";
  const auto expression = CompileLambda(
    context, lambda, kSubject,
    "the parameter is the value being analyzed, as in ... | (lambda x: "
    "upper(x))");
  const bool identity = expression == kInput;
  pg::Options options;
  if (!identity) {
    Put(options, pg::tokenizer_options::kSqlExpression.name,
        duckdb::Value{expression});
  }
  return {
    .definition = lambda.ToString(),
    .options =
      pg::BuildStage(identity ? pg::tokenizer_options::kKeywordGroup.name
                              : pg::tokenizer_options::kSqlGroup.name,
                     std::move(options), {}, kSubject),
  };
}

duckdb::unique_ptr<duckdb::ParsedExpression> ParseLambda(
  std::string_view source) {
  auto parsed = duckdb::Parser::GetBuiltinParser().ParseExpressionList(source);
  SDB_ASSERT(parsed.size() == 1 && parsed[0]->GetExpressionClass() ==
                                     duckdb::ExpressionClass::LAMBDA);
  return std::move(parsed[0]);
}

TokenizerValue BindTokenizer(
  duckdb::ClientContext& context,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed,
  std::string_view operation);

TokenizerValue BindDefinition(duckdb::ClientContext& context,
                              std::string_view definition,
                              std::string_view operation) {
  auto parsed =
    duckdb::Parser::GetBuiltinParser().ParseExpressionList(definition);
  if (parsed.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("\"", definition, "\" is not a ", kTokenizerValueTypeName));
  }
  return BindTokenizer(context, std::move(parsed[0]), operation);
}

TokenizerValue TakeValueFrom(duckdb::ClientContext& context,
                             duckdb::unique_ptr<duckdb::Expression>& expr,
                             std::string_view operation) {
  if (auto* constructed = ConstructedValue(*expr)) {
    auto value = std::move(constructed->value);
    expr = TokenizerPlaceholder();
    return value;
  }
  if (expr->GetReturnType() == duckdb::FunctionSignature::LambdaSourceType()) {
    const auto lambda = ParseLambda(duckdb::StringValue::Get(
      expr->Cast<duckdb::BoundConstantExpression>().GetValue()));
    expr = TokenizerPlaceholder();
    return LambdaStage(context, lambda->Cast<duckdb::LambdaExpression>());
  }
  if (auto* list = TokenizerListValue(*expr)) {
    std::vector<TokenizerValue> branches;
    for (auto& branch : list->GetChildrenMutable()) {
      branches.push_back(TakeValueFrom(context, branch, operation));
    }
    expr = TokenizerPlaceholder();
    return MakeUnion(std::move(branches));
  }
  if (expr->HasParameter() || !expr->IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(operation, ": the ", kTokenizerValueTypeName,
                            " must be a constant"));
  }
  const auto value = duckdb::ExpressionExecutor::EvaluateScalar(context, *expr);
  const auto definition = [&](const duckdb::Value& item) -> std::string_view {
    if (item.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG(operation, ": the ", kTokenizerValueTypeName,
                              " must not be NULL"));
    }
    return duckdb::StringValue::Get(item);
  };
  if (!IsTokenizerList(expr->GetReturnType())) {
    return BindDefinition(context, definition(value), operation);
  }
  std::vector<TokenizerValue> branches;
  for (const auto& item : duckdb::ListValue::GetChildren(value)) {
    branches.push_back(BindDefinition(context, definition(item), operation));
  }
  return MakeUnion(std::move(branches));
}

TokenizerValue TakeValue(duckdb::BindScalarFunctionInput& input,
                         duckdb::idx_t i, std::string_view operation) {
  return TakeValueFrom(input.GetClientContext(), input.GetArguments()[i],
                       operation);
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
                          ? AsView(members[idx])
                          : std::string_view{"NULL"});
      }
      definition.push_back(']');
      return duckdb::StringVector::AddString(result, definition);
    });
  return true;
}

duckdb::unique_ptr<duckdb::FunctionData> MakeValue(
  duckdb::ClientContext& context, const pg::OptionGroup& group,
  std::span<const duckdb::unique_ptr<duckdb::Expression>> args,
  TokenizerValue* base) {
  const auto name = ConstructorName(group);
  const auto operation = absl::StrCat(name, "()");
  const auto flat = ConstructorOptions(group);
  SDB_ASSERT(args.size() == flat.size());
  auto given = GatherOptions(context, name, flat, args);
  auto bind = duckdb::make_uniq<TokenizerValueBindData>();
  auto& value = bind->value;
  value.definition = Definition(name, base ? base->definition : "", given);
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
  return MakeValue(input.GetClientContext(), group, input.GetArguments(),
                   nullptr);
}

duckdb::unique_ptr<duckdb::FunctionData> BindWrapperConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = FindConstructorGroup(
    input.GetBoundFunction().GetName().GetIdentifierName());
  auto base = TakeValue(input, 0, absl::StrCat(ConstructorName(group), "()"));
  return MakeValue(input.GetClientContext(), group,
                   std::span{input.GetArguments()}.subspan(1), &base);
}

void AppendStage(pg::TokenizerOptionsList& stages,
                 irs::analysis::TokenizerOptions options) {
  if (auto* pipeline = std::get_if<irs::analysis::PipelineTokenizer::Options>(
        &options.config)) {
    for (auto& child : pipeline->children) {
      stages.push_back(std::move(child));
    }
    return;
  }
  stages.push_back(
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
  auto bind = duckdb::make_uniq<TokenizerValueBindData>();
  bind->value.definition = absl::StrCat(lhs.definition, " | ", rhs.definition);
  bind->value.options =
    pg::BuildStage(irs::analysis::PipelineTokenizer::type_name(), {},
                   std::move(stages), kOperation);
  return bind;
}

duckdb::unique_ptr<duckdb::FunctionData> BindFilterConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = pg::tokenizer_options::kFilterTokensGroup;
  const auto name = ConstructorName(group);
  auto& context = input.GetClientContext();
  const auto source = input.TryGetConstant(0);
  SDB_ASSERT(source && !source->IsNull());
  const auto parsed = ParseLambda(duckdb::StringValue::Get(*source));
  const auto& lambda = parsed->Cast<duckdb::LambdaExpression>();
  const auto predicate =
    CompileLambda(context, lambda, absl::StrCat(name, "(): the lambda"),
                  "the parameter is the token being tested, as in "
                  "filter_tokens(lambda x: length(x) > 2)");
  auto given = GatherOptions(context, name, ConstructorOptions(group),
                             std::span{input.GetArguments()}.subspan(1));
  const auto written = lambda.ToString();
  auto bind = duckdb::make_uniq<TokenizerValueBindData>();
  auto& value = bind->value;
  value.definition = Definition(
    name, std::string_view{written}.substr(1, written.size() - 2), given);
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
  if (value.id() == duckdb::LogicalTypeId::GEOMETRY) {
    ValidateGeometryCRS84(value, kOperation);
    return value;
  }
  if (value.IsJSONType()) {
    return value;
  }
  return TextValueType(context, kOperation, value);
}

duckdb::unique_ptr<duckdb::FunctionData> BindTokenizerLexize(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& fn = input.GetBoundFunction();
  auto value = TakeValue(input, 0, "ts_lexize()");
  fn.GetArguments()[1] =
    ApplyValueType(context, input.GetArguments()[1]->GetReturnType());
  return BindApply<1>(
    context, fn, value.definition, BindsSql(value.options),
    [&] { return std::move(value.options); }, false);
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
  return TokenType(function_child_types[0]) == duckdb::LogicalTypeId::BLOB
           ? duckdb::LogicalType::BLOB
           : duckdb::LogicalType::VARCHAR;
}

duckdb::unique_ptr<duckdb::FunctionData> BindLambdaTokens(
  duckdb::BindScalarFunctionInput& input) {
  auto& fn = input.GetBoundFunction();
  const auto& tokens = input.GetArguments()[0]->GetReturnType();
  const auto element = TokenType(tokens);
  if (element != duckdb::LogicalTypeId::VARCHAR &&
      element != duckdb::LogicalTypeId::BLOB &&
      element != duckdb::LogicalTypeId::SQLNULL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG(fn.GetName().GetIdentifierName(), "(): takes text or bytes, not ",
              tokens.ToString()));
  }
  auto list = duckdb::LogicalType::LIST(element == duckdb::LogicalTypeId::BLOB
                                          ? duckdb::LogicalType::BLOB
                                          : duckdb::LogicalType::VARCHAR);
  fn.GetArguments()[0] = list;
  fn.SetReturnType(std::move(list));
  return nullptr;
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
  auto& signature = fn.GetSignature();
  signature.AddParameter(duckdb::Identifier{"value"}, std::move(value_type));
  AddOptions(signature, SignatureOptions(group),
             duckdb::FunctionParameterKind::STANDARD);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  return fn;
}

duckdb::ScalarFunction MakeConstructor(
  const pg::OptionGroup& group, duckdb::LogicalType base = TokenizerType()) {
  const bool wrapper = group.kind == pg::TemplateKind::Wrapper;
  duckdb::ScalarFunction fn{
    {},
    TokenizerType(),
    ConstructTokenizer,
    wrapper ? BindWrapperConstructor : BindConstructor,
  };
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
  duckdb::ScalarFunction fn{
    {},
    TokenizerType(),
    ConstructTokenizer,
    BindFilterConstructor,
  };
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
  duckdb::ScalarFunction fn{
    {std::move(lhs), std::move(rhs)},
    TokenizerType(),
    ConstructTokenizer,
    BindPipe,
  };
  fn.GetSignature().SetTypeScoped();
  return fn;
}

duckdb::ScalarFunction MakeLambdaFunction() {
  duckdb::ScalarFunction fn{
    {},
    duckdb::LogicalType::LIST(duckdb::LogicalType::ANY),
    UnrewrittenLambdaCall,
    BindLambdaTokens,
  };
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

void UnionLambdas(duckdb::FunctionExpression& function) {
  if (function.FunctionName().GetIdentifierName() != "list_value") {
    return;
  }
  for (auto& arg : function.GetArgumentsMutable()) {
    auto& expr = arg.GetExpressionMutable();
    if (expr->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA) {
      expr = duckdb::make_uniq<duckdb::CastExpression>(
        TokenizerType(), duckdb::ConstantExpression::String(expr->ToString()));
    }
  }
}

void NameOptionalOptions(duckdb::FunctionExpression& function) {
  if (function.IsOperator() || !function.GetQualifiedName().Schema().empty()) {
    return;
  }
  const auto name =
    absl::AsciiStrToLower(function.FunctionName().GetIdentifierName());
  const auto* group =
    absl::c_find_if(pg::tokenizer_options::kTokenizerSubgroups,
                    [&](const pg::OptionGroup& candidate) {
                      return (candidate.kind == pg::TemplateKind::Tokenizer ||
                              candidate.kind == pg::TemplateKind::Wrapper) &&
                             ConstructorName(candidate) == name;
                    });
  if (group == std::end(pg::tokenizer_options::kTokenizerSubgroups)) {
    return;
  }
  const auto flat = group->FlatOptions();
  bool base = group->kind == pg::TemplateKind::Wrapper;
  size_t position = 0;
  for (auto& arg : function.GetArgumentsMutable()) {
    if (arg.HasName()) {
      continue;
    }
    if (base) {
      base = false;
      auto& expr = arg.GetExpressionMutable();
      if (expr->GetExpressionClass() == duckdb::ExpressionClass::FUNCTION &&
          expr->Cast<duckdb::FunctionExpression>()
              .FunctionName()
              .GetIdentifierName() == "list_value") {
        expr = duckdb::make_uniq<duckdb::CastExpression>(TokenizerType(),
                                                         std::move(expr));
      }
      continue;
    }
    if (position < flat.size() &&
        flat[position].type == pg::OptionInfo::Type::Lambda) {
      ++position;
      if (arg.GetExpression().GetExpressionClass() ==
          duckdb::ExpressionClass::LAMBDA) {
        continue;
      }
    }
    if (position == flat.size()) {
      return;
    }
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
      _context{context} {}

 protected:
  duckdb::BindResult BindExpression(
    duckdb::unique_ptr<duckdb::ParsedExpression>& expr, duckdb::idx_t depth,
    bool root_expression) final {
    if (expr->GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
      auto& function = expr->Cast<duckdb::FunctionExpression>();
      UnionLambdas(function);
      NameOptionalOptions(function);
    }
    if (expr->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return duckdb::ConstantBinder::BindExpression(expr, depth,
                                                    root_expression);
    }
    const auto name = expr->ToString();
    auto* dictionary =
      duckdb::Catalog::GetEntry<catalog::TokenizerCatalogEntry>(
        _context,
        duckdb::QualifiedName::Parse(
          name, duckdb::Settings::Get<duckdb::PreserveIdentifierCaseSetting>(
                  _context)),
        duckdb::OnEntryNotFound::RETURN_NULL)
        .get();
    if (!dictionary) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
        ERR_MSG("text search dictionary \"", name, "\" does not exist"));
    }
    return duckdb::BindResult{
      duckdb::make_uniq<duckdb::BoundConstantExpression>(
        duckdb::Value{dictionary->Definition()}.WithType(TokenizerType()))};
  }

 private:
  duckdb::ClientContext& _context;
};

TokenizerValue BindTokenizer(
  duckdb::ClientContext& context,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed,
  std::string_view operation) {
  if (parsed->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA) {
    return LambdaStage(context, parsed->Cast<duckdb::LambdaExpression>());
  }
  auto binder = duckdb::Binder::CreateBinder(context);
  DictionaryBinder dictionary_binder{*binder, context, operation};
  auto bound = dictionary_binder.Bind(parsed);
  const auto& type = bound->GetReturnType();
  if (!IsTokenizerType(type) && !IsTokenizerList(type)) {
    if (type.id() == duckdb::LogicalTypeId::LIST) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("\"", parsed->ToString(),
                              "\" tokenizes a value instead of "
                              "defining a ",
                              kTokenizerValueTypeName),
                      ERR_HINT("give optional options by name, as in "
                               "stem_words(locale := 'en_US.UTF-8')"));
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("\"", parsed->ToString(), "\" is not a ",
                            kTokenizerValueTypeName, " but ", type.ToString()));
  }
  return TakeValueFrom(context, bound, operation);
}

}  // namespace

duckdb::LogicalType TokenizerType() {
  return duckdb::LogicalType{duckdb::LogicalType::VARCHAR}.WithAlias(
    std::string{kTokenizerValueTypeName});
}

CompiledTokenizer CompileTokenizerDefinition(
  duckdb::ClientContext& context, std::string_view definition,
  duckdb::unique_ptr<duckdb::ParsedExpression> parsed) {
  if (!parsed) {
    auto list =
      duckdb::Parser::GetBuiltinParser().ParseExpressionList(definition);
    SDB_ASSERT(list.size() == 1);
    parsed = std::move(list[0]);
  }
  auto value =
    BindTokenizer(context, std::move(parsed), "CREATE TEXT SEARCH DICTIONARY");
  return {.options = std::move(value.options),
          .definition = std::move(value.definition)};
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
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  fn.GetSignature().SetTypeScoped();
  return fn;
}

void RegisterTokenizerFunctions(duckdb::ExtensionLoader& loader) {
  loader.RegisterType(std::string{kTokenizerValueTypeName}, TokenizerType());
  loader.RegisterCastFunction(duckdb::LogicalType::LIST(TokenizerType()),
                              TokenizerType(),
                              duckdb::BoundCastInfo{CastTokenizerList}, 1);
  const auto lambda = duckdb::FunctionSignature::LambdaSourceType();
  for (const auto& type : {TokenizerType(), lambda}) {
    loader.RegisterCastFunction(
      type, duckdb::LogicalType::VARCHAR,
      duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, -1);
  }
  {
    duckdb::ScalarFunctionSet set{duckdb::Identifier{"|"}};
    for (const auto& lhs : {TokenizerType(), lambda}) {
      for (const auto& rhs : {TokenizerType(), lambda}) {
        set.AddFunction(MakePipe(lhs, rhs));
      }
    }
    loader.RegisterFunction(std::move(set));
  }
  {
    const auto& keyword = pg::tokenizer_options::kKeywordGroup;
    duckdb::ScalarFunctionSet set{duckdb::Identifier{keyword.name}};
    set.AddFunction(MakeConstructor(keyword));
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
    loader.RegisterFunction(std::move(set));
  }
}

}  // namespace sdb::connector
