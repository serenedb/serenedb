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

#include "server/function/search/tokenizer_functions.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <span>
#include <vector>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/combine_types.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/definition/tree.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/rights/rights.hpp"
#include "server/catalog/tokenizer/features.hpp"
#include "server/catalog/tokenizer/options.hpp"
#include "server/catalog/tokenizer/sql.hpp"
#include "server/catalog/tokenizer/tsdictionary.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/dml/insert_limits.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/search/list_token_sink.hpp"
#include "server/function/set.hpp"
#include "server/optimizer/search/geo_validate.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/parser.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/index/expression.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/index_terms.hpp"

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
  return irs::FindIf(
    pg::tokenizer_options::kTokenizerSubgroups, [&](const auto& group) {
      return IsUserTemplate(group) && ConstructorName(group) == name;
    });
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
  std::shared_ptr<irs::analysis::TokenizerPool> pool;
  bool needs_context = false;

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto copy = std::make_unique<TokenizerFunctionBindData>();
    copy->pool = pool;
    copy->needs_context = needs_context;
    return copy;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return pool == irs::utils::downCast<TokenizerFunctionBindData>(other).pool;
  }
};

struct TokenizerFunctionLocalState final : public duckdb::FunctionLocalState {
  irs::analysis::TokenizerPool::Lease wrapper;
  irs::TokenSink writer;
  std::vector<duckdb::string_t> tokens;
};

std::unique_ptr<duckdb::FunctionLocalState> InitLocalState(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
  duckdb::FunctionData* bind_data) {
  const auto& data =
    irs::utils::downCast<TokenizerFunctionBindData>(*bind_data);
  auto local = std::make_unique<TokenizerFunctionLocalState>();
  local->wrapper = irs::analysis::TokenizerPool::Acquire(
    data.pool,
    data.needs_context || state.HasContext() ? &state.GetContext() : nullptr);
  return local;
}

TokenizerFunctionLocalState& LocalState(duckdb::ExpressionState& state) {
  return irs::utils::downCast<TokenizerFunctionLocalState>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state));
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
  const auto& selection = *elements.sel;
  const bool dense = !selection.IsSet() && elements.validity.CannotHaveNull();
  sink.FillTokenLists(*local.wrapper, [&](auto&& fill) {
    for (uint32_t r = 0; r < count; ++r) {
      const auto idx = lists.sel->get_index(r);
      if (!lists.validity.RowIsValid(idx)) {
        sink.SetNull(r);
        continue;
      }
      const auto& entry = entries[idx];
      if (entry.length == 0) {
        continue;
      }
      if (dense) {
        fill(r, {members + entry.offset, entry.length});
        continue;
      }
      tokens.clear();
      const auto end = entry.offset + entry.length;
      for (auto k = entry.offset; k < end; ++k) {
        const auto m = selection.get_index(k);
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
  return type.Oid() == irs::pg::kSdbTokenizer;
}

bool IsLambdaSourceType(const duckdb::LogicalType& type) {
  return type.Oid() == irs::pg::kSdbLambda;
}

bool IsTokenizerList(const duckdb::LogicalType& type) {
  if (type.id() != duckdb::LogicalTypeId::LIST) {
    return false;
  }
  const auto& element = duckdb::ListType::GetChildType(type);
  return IsTokenizerType(element) || IsLambdaSourceType(element);
}

duckdb::LogicalType TextValueType(std::string_view operation,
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
    if (duckdb::CastFunctionSet::Get().ImplicitCastCost(value, accepted) >= 0) {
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
  bool defaulted;
};

bool ReadsServerFiles(duckdb::BindScalarFunctionInput& input) {
  if (!input.HasBinder()) {
    return static_cast<bool>(
      catalog::Check(input.Role(), duckdb::RoleCapability::ReadServerFiles));
  }
  auto& binder = input.GetBinder();
  return binder.Scope().unchecked ||
         catalog::Check(binder.ActsAs(),
                        duckdb::RoleCapability::ReadServerFiles);
}

std::vector<GivenOption> GatherOptions(duckdb::BindScalarFunctionInput& input,
                                       std::string_view name,
                                       std::span<const pg::OptionInfo> flat,
                                       duckdb::idx_t first) {
  std::vector<GivenOption> given;
  for (size_t i = 0; i < flat.size(); ++i) {
    auto& arg = *input.GetArguments()[first + i];
    auto read = arg.IsFoldable() ? input.TryGetConstant(first + i)
                                 : input.GetConstant(first + i);
    if (!read) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(flat[i].ErrorMessage(absl::StrCat(name, "()"),
                                     duckdb::ExpressionExecutor::EvaluateScalar(
                                       input.GetClientContext(), arg)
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
        !duckdb::StringValue::Get(value).empty() && !ReadsServerFiles(input)) {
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
std::unique_ptr<duckdb::FunctionData> ApplyPool(
  duckdb::BoundScalarFunction& fn,
  std::shared_ptr<irs::analysis::TokenizerPool> pool, bool needs_context,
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

  auto bind = std::make_unique<TokenizerFunctionBindData>();
  bind->pool = std::move(pool);
  bind->needs_context = needs_context;
  return bind;
}

void SerializeLexize(duckdb::Serializer& serializer,
                     const duckdb::optional_ptr<duckdb::FunctionData> bind_data,
                     const duckdb::BoundScalarFunction& /*fn*/) {
  const auto& data =
    irs::utils::downCast<TokenizerFunctionBindData>(*bind_data);
  serializer.WriteProperty(100, "needs_context", data.needs_context);
  serializer.WriteProperty(101, "tokenizer",
                           search::BoundPoolKey(data.pool->Config()));
}

irs::analysis::BoundTokenizerOptions FromPoolKey(std::string_view key) {
  key.remove_prefix(1);
  duckdb::MemoryStream stream{
    const_cast<duckdb::data_ptr_t>(
      reinterpret_cast<duckdb::const_data_ptr_t>(key.data())),
    key.size()};
  duckdb::BinaryDeserializer deserializer{stream};
  irs::analysis::BoundTokenizerOptions bound;
  irs::utils::ReadTuple(deserializer, bound);
  return bound;
}

std::unique_ptr<duckdb::FunctionData> ApplyLexizePool(
  duckdb::BoundScalarFunction& fn,
  std::shared_ptr<irs::analysis::TokenizerPool> pool, bool needs_context) {
  fn.SetSerializeCallback(SerializeLexize);
  return ApplyPool<1>(fn, std::move(pool), needs_context, false);
}

std::shared_ptr<irs::analysis::TokenizerPool> BindPool(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const duckdb::LogicalType& input, std::string_view definition, bool binds_sql,
  absl::FunctionRef<irs::analysis::TokenizerOptions()> options) {
  std::shared_ptr<irs::analysis::TokenizerPool> pool;
  bool built = false;
  if (binds_sql) {
    auto bound = BindOptions(context, options(), input);
    pool = irs::analysis::TokenizerPool::Get(search::BoundPoolKey(bound), [&] {
      built = true;
      return std::move(bound);
    });
  } else {
    pool = irs::analysis::TokenizerPool::Get(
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

std::unique_ptr<duckdb::FunctionData> Bind(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& fn = input.GetBoundFunction();
  const std::string name = fn.GetName().GetIdentifierName();
  const auto& group = FindConstructorGroup(name);
  const auto flat = SignatureOptions(group);
  auto& args = input.GetArguments();
  SDB_ASSERT(args.size() == flat.size() + 1);
  auto& value_type = fn.GetArguments()[0];
  if (value_type.id() == duckdb::LogicalTypeId::ANY) {
    const auto& value = args[0]->GetReturnType();
    const auto operation = absl::StrCat(name, "()");
    value_type = group.input == pg::TemplateInput::Text
                   ? TextValueType(operation, value)
                   : GeoValueType(operation, value);
  }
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

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    auto copy = std::make_unique<TokenizerValueBindData>();
    copy->value = {.definition = value.definition,
                   .full_definition = value.full_definition,
                   .options = irs::analysis::Clone(value.options)};
    return copy;
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return value.definition ==
           irs::utils::downCast<TokenizerValueBindData>(other).value.definition;
  }
};

const std::shared_ptr<duckdb::ScalarFunctionInfo>& ConstructorInfo() {
  static const auto kInfo = std::make_shared<duckdb::ScalarFunctionInfo>();
  return kInfo;
}

void ConstructTokenizer(duckdb::DataChunk& /*args*/,
                        duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  const auto& value =
    irs::utils::downCast<TokenizerValueBindData>(
      *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
         .BindInfo())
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

std::unique_ptr<duckdb::Expression> TokenizerConstant(
  const TokenizerValue& value) {
  return std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value{value.full_definition}.WithType(TokenizerType()));
}

TokenizerValueBindData* ConstructedValue(duckdb::Expression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return nullptr;
  }
  auto& call = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  if (call.Function().GetFunctionInfo() != ConstructorInfo()) {
    return nullptr;
  }
  return &irs::utils::downCast<TokenizerValueBindData>(*call.BindInfo());
}

TokenizerValue MakeUnion(std::vector<TokenizerValue> branches) {
  constexpr std::string_view kOperation = "[...]";
  SDB_ASSERT(!branches.empty());
  TokenizerValue value;
  value.definition = "[";
  value.full_definition = "[";
  pg::TokenizerOptionsList children;
  children.reserve(branches.size());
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
  auto& call = irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  if (duckdb::BoundCastExpression::IsCast(call)) {
    return IsTokenizerType(call.GetReturnType())
             ? TokenizerListValue(
                 *duckdb::BoundCastExpression::ChildMutable(call))
             : nullptr;
  }
  return IsTokenizerList(call.GetReturnType()) &&
             call.Function().GetPrimaryName() == "list_value"
           ? &call
           : nullptr;
}

constexpr std::string_view kListValue = "list_value";

const duckdb::FunctionExpression* AsCall(const duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::FUNCTION) {
    return nullptr;
  }
  const auto& fn = irs::utils::downCast<duckdb::FunctionExpression>(expr);
  return fn.IsOperator() ? nullptr : &fn;
}

bool IsPlainCall(const duckdb::FunctionExpression& fn) {
  return !fn.GetQualifiedName().IsQualified();
}

bool IsPipe(const duckdb::ParsedExpression& expr) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::FUNCTION) {
    return false;
  }
  const auto& fn = irs::utils::downCast<duckdb::FunctionExpression>(expr);
  return fn.IsOperator() && fn.GetArguments().size() == 2 &&
         fn.FunctionName().GetIdentifierName() == "|";
}

const pg::OptionGroup* AsTemplateCall(const duckdb::ParsedExpression& expr) {
  const auto* fn = AsCall(expr);
  return fn && IsPlainCall(*fn)
           ? FindTemplate(fn->FunctionName().GetIdentifierName())
           : nullptr;
}

const duckdb::FunctionExpression* AsListLiteral(
  const duckdb::ParsedExpression& expr) {
  const auto* fn = AsCall(expr);
  return fn && IsPlainCall(*fn) &&
             fn->FunctionName().GetIdentifierName() == kListValue
           ? fn
           : nullptr;
}

void RejectNestedAnalyzers(const duckdb::ParsedExpression& expr) {
  if (const auto* group = AsTemplateCall(expr)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("\"", ConstructorName(*group),
              "\" is a text search template and cannot be nested inside "
              "an SQL expression"),
      ERR_HINT("chain analyzers with |, or call the SQL function as "
               "pg_catalog.",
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
  const auto& names =
    irs::utils::downCast<duckdb::ColumnRefExpression>(expr).ColumnNames();
  return names.size() == 1 && names[0].GetIdentifierName() == name;
}

bool RenameParameter(std::unique_ptr<duckdb::ParsedExpression>& expr,
                     std::string_view param) {
  const bool input = IsColumn(*expr, irs::analysis::kInputColumn);
  if (expr->GetExpressionClass() == duckdb::ExpressionClass::PARAMETER ||
      (input && param != irs::analysis::kInputColumn)) {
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
    expr = std::make_unique<duckdb::ColumnRefExpression>(
      duckdb::Identifier{irs::analysis::kInputColumn});
    return true;
  }
  bool used = false;
  duckdb::ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<duckdb::ParsedExpression>& child) {
      used = RenameParameter(child, param) || used;
    });
  return used;
}

std::string Printed(duckdb::Binder& binder,
                    const duckdb::ParsedExpression& tree) {
  return catalog::Printer{binder.View(), 0}.Expression(tree);
}

std::unique_ptr<duckdb::ParsedExpression> CompileLambda(
  const duckdb::LambdaExpression& lambda, std::string_view subject,
  std::string_view hint) {
  const auto params = lambda.ExtractColumnRefExpressions();
  if (params.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG(subject, " takes exactly one parameter"),
                    ERR_HINT(hint));
  }
  const auto param = params.front().get().GetColumnName().GetIdentifierName();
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

TokenizerValue LambdaStage(duckdb::Binder& binder,
                           const duckdb::LambdaExpression& source) {
  constexpr std::string_view kSubject = "a lambda stage";
  const auto referring = source.Copy();
  duckdb::ReferToTypes(binder, *referring);
  const auto& lambda =
    irs::utils::downCast<duckdb::LambdaExpression>(*referring);
  const auto body = CompileLambda(
    lambda, kSubject,
    "the parameter is the value being analyzed, as in ... | (lambda x: "
    "upper(x))");
  const bool identity = IsColumn(*body, irs::analysis::kInputColumn);
  pg::Options options;
  if (!identity) {
    Put(options, pg::tokenizer_options::kSqlExpression.name,
        duckdb::Value{Printed(binder, *body)});
  }
  auto written = Printed(binder, lambda);
  return {
    .definition = written,
    .full_definition = std::move(written),
    .options =
      pg::BuildStage(identity ? pg::tokenizer_options::kKeywordGroup.name
                              : pg::tokenizer_options::kSqlGroup.name,
                     std::move(options), {}, kSubject),
  };
}

TokenizerValue BindTokenizer(duckdb::Binder& parent,
                             std::unique_ptr<duckdb::ParsedExpression> parsed,
                             std::string_view operation);

std::shared_ptr<duckdb::Binder> StoredBinder(duckdb::Binder& parent) {
  auto binder = duckdb::Binder::CreateBinder(parent.context, &parent);
  duckdb::EnterUnchecked(*binder);
  return binder;
}

TokenizerValue ValueOf(duckdb::Binder& parent,
                       const catalog::Object& dictionary,
                       std::string_view operation) {
  const auto binder = StoredBinder(parent);
  if (auto directory = ConnectionContext::Get(parent.context)
                         .Transaction()
                         .DirectoryHolding(dictionary)) {
    binder->EnterDirectory(std::move(directory));
  }
  return BindTokenizer(
    *binder,
    duckdb::Parser::GetBuiltinParser().ParseSingleExpression(
      Printed(*binder, *dictionary.As<catalog::DictionaryDefinition>().stages)),
    operation);
}

TokenizerValue BindDefinition(duckdb::Binder& binder,
                              std::string_view definition,
                              std::string_view operation) {
  auto parsed =
    duckdb::Parser::GetBuiltinParser().ParseExpressionList(definition);
  if (parsed.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("\"", definition, "\" is not a ", kTokenizerValueTypeName));
  }
  if (parsed[0]->GetExpressionClass() == duckdb::ExpressionClass::COLUMN_REF) {
    return ValueOf(binder,
                   binder.GetNamed(catalog::NameSet::Dictionaries, definition,
                                   catalog::AclMode::NoRights),
                   operation);
  }
  return BindTokenizer(binder, std::move(parsed[0]), operation);
}

bool HoldsLambdaSource(const duckdb::Expression& expr) {
  if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& call =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
    return duckdb::BoundCastExpression::IsCast(call) &&
           HoldsLambdaSource(duckdb::BoundCastExpression::Child(call));
  }
  return IsLambdaSourceType(expr.GetReturnType());
}

TokenizerValue TakeValueFrom(duckdb::Binder& binder,
                             std::unique_ptr<duckdb::Expression>& expr,
                             std::string_view operation) {
  if (auto* constructed = ConstructedValue(*expr)) {
    auto value = std::move(constructed->value);
    expr = TokenizerConstant(value);
    return value;
  }
  if (auto* list = TokenizerListValue(*expr)) {
    std::vector<TokenizerValue> branches;
    branches.reserve(list->GetChildrenMutable().size());
    for (auto& branch : list->GetChildrenMutable()) {
      branches.push_back(TakeValueFrom(binder, branch, operation));
    }
    auto value = MakeUnion(std::move(branches));
    expr = TokenizerConstant(value);
    return value;
  }
  if (expr->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (!expr->IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(operation, ": the ", kTokenizerValueTypeName,
                            " must be a constant"));
  }
  SDB_ASSERT(expr->GetReturnType().InternalType() ==
             duckdb::PhysicalType::VARCHAR);
  const auto value =
    duckdb::ExpressionExecutor::EvaluateScalar(binder.context, *expr);
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG(operation, ": the ", kTokenizerValueTypeName,
                            " must not be NULL"));
  }
  const auto& definition = duckdb::StringValue::Get(value);
  return HoldsLambdaSource(*expr)
           ? BindDefinition(*StoredBinder(binder), definition, operation)
           : BindDefinition(binder, definition, operation);
}

std::shared_ptr<duckdb::Binder> BinderOf(
  duckdb::BindScalarFunctionInput& input) {
  return input.HasBinder()
           ? input.GetBinder().shared_from_this()
           : duckdb::Binder::CreateBinder(input.GetClientContext());
}

TokenizerValue TakeValue(duckdb::BindScalarFunctionInput& input,
                         duckdb::idx_t i, std::string_view operation) {
  return TakeValueFrom(*BinderOf(input), input.GetArguments()[i], operation);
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

std::unique_ptr<duckdb::FunctionData> MakeValue(
  duckdb::BindScalarFunctionInput& input, const pg::OptionGroup& group,
  duckdb::idx_t first, TokenizerValue* base) {
  const auto name = ConstructorName(group);
  const auto operation = absl::StrCat(name, "()");
  const auto flat = ConstructorOptions(group);
  SDB_ASSERT(input.GetArguments().size() == first + flat.size());
  auto given = GatherOptions(input, name, flat, first);
  auto bind = std::make_unique<TokenizerValueBindData>();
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

std::unique_ptr<duckdb::FunctionData> BindConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = FindConstructorGroup(
    input.GetBoundFunction().GetName().GetIdentifierName());
  return MakeValue(input, group, 0, nullptr);
}

std::unique_ptr<duckdb::FunctionData> BindWrapperConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = FindConstructorGroup(
    input.GetBoundFunction().GetName().GetIdentifierName());
  auto base = TakeValue(input, 0, absl::StrCat(ConstructorName(group), "()"));
  return MakeValue(input, group, 1, &base);
}

void AppendStage(pg::TokenizerOptionsList& stages,
                 irs::analysis::TokenizerOptions options) {
  if (auto* pipeline =
        std::get_if<irs::analysis::PipelineConfig::Options>(&options.config)) {
    for (auto& child : pipeline->children) {
      irs::analysis::PipelineConfig::AppendStage(stages, std::move(child));
    }
    return;
  }
  irs::analysis::PipelineConfig::AppendStage(
    stages,
    std::make_unique<irs::analysis::TokenizerOptions>(std::move(options)));
}

std::unique_ptr<duckdb::FunctionData> BindPipe(
  duckdb::BindScalarFunctionInput& input) {
  constexpr std::string_view kOperation = "|";
  auto lhs = TakeValue(input, 0, kOperation);
  auto rhs = TakeValue(input, 1, kOperation);
  pg::TokenizerOptionsList stages;
  AppendStage(stages, std::move(lhs.options));
  AppendStage(stages, std::move(rhs.options));
  absl::StrAppend(&lhs.definition, " | ", rhs.definition);
  absl::StrAppend(&lhs.full_definition, " | ", rhs.full_definition);
  auto bind = std::make_unique<TokenizerValueBindData>();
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

std::unique_ptr<duckdb::FunctionData> BindFilterConstructor(
  duckdb::BindScalarFunctionInput& input) {
  const auto& group = pg::tokenizer_options::kFilterTokensGroup;
  const auto name = ConstructorName(group);
  const auto source = input.TryGetConstant(0);
  SDB_ASSERT(source && !source->IsNull());
  const auto parsed = duckdb::Parser::GetBuiltinParser().ParseSingleExpression(
    duckdb::StringValue::Get(*source));
  SDB_ASSERT(parsed->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA);
  const auto binder = StoredBinder(*BinderOf(input));
  duckdb::ReferToTypes(*binder, *parsed);
  const auto& lambda = irs::utils::downCast<duckdb::LambdaExpression>(*parsed);
  const auto predicate = Printed(
    *binder, *CompileLambda(lambda, absl::StrCat(name, "(): the lambda"),
                            "the parameter is the token being tested, as in "
                            "filter_tokens(lambda x: length(x) > 2)"));
  auto given = GatherOptions(input, name, ConstructorOptions(group), 1);
  const auto written = Printed(*binder, lambda);
  const auto unwrapped =
    std::string_view{written}.substr(1, written.size() - 2);
  auto bind = std::make_unique<TokenizerValueBindData>();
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

duckdb::LogicalType ApplyValueType(const duckdb::LogicalType& value) {
  constexpr std::string_view kOperation = "ts_lexize()";
  if (value.id() == duckdb::LogicalTypeId::GEOMETRY || value.IsJSONType()) {
    return GeoValueType(kOperation, value);
  }
  return TextValueType(kOperation, value);
}

std::unique_ptr<duckdb::FunctionData> BindTokenizerLexize(
  duckdb::BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& fn = input.GetBoundFunction();
  auto value = TakeValue(input, 0, "ts_lexize()");
  fn.GetArguments()[1] =
    ApplyValueType(input.GetArguments()[1]->GetReturnType());
  const bool binds_sql = irs::analysis::RunsSql(value.options);
  auto pool = BindPool(
    context, fn, irs::analysis::ElementType(fn.GetArguments()[1]),
    value.definition, binds_sql, [&] { return std::move(value.options); });
  return ApplyLexizePool(fn, std::move(pool), binds_sql);
}

duckdb::LogicalType BindTokenLambda(
  duckdb::ClientContext& /*context*/,
  std::span<const duckdb::LogicalType> function_child_types,
  duckdb::idx_t parameter_idx,
  duckdb::optional_ptr<duckdb::BindLambdaContext> /*bind_lambda_context*/) {
  if (parameter_idx != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("the lambda of a token filter takes exactly one parameter"));
  }
  return irs::analysis::ResolveTokenType(function_child_types[0]);
}

std::unique_ptr<duckdb::FunctionData> BindLambdaTokens(
  duckdb::BindScalarFunctionInput& input) {
  auto& fn = input.GetBoundFunction();
  const auto& tokens = input.GetArguments()[0]->GetReturnType();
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
  return nullptr;
}

std::unique_ptr<duckdb::Expression> RewriteLambdaCall(
  duckdb::FunctionBindExpressionInput& input) {
  auto& children = input.children;
  SDB_ASSERT(children.size() == 2);
  const std::string name = input.bound_function.GetName().GetIdentifierName();
  const auto& type =
    irs::utils::downCast<duckdb::BoundLambdaExpression>(*children[1])
      .LambdaExpr()
      ->GetReturnType();
  if (type != duckdb::LogicalType::BOOLEAN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, "(): the lambda must return BOOLEAN, got ",
                            type.ToString()));
  }
  duckdb::FunctionBinder binder{input.context};
  std::unique_ptr<irs::pg::SqlErrorData> error;
  auto filtered = binder.BindScalarFunction(duckdb::Identifier{"list_filter"},
                                            std::move(children), error);
  if (!filtered) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(name, "(): ", error->errmsg));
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

duckdb::ScalarFunction ConstructorFunction(
  std::vector<duckdb::LogicalType> arguments,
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
  const duckdb::FunctionSet<duckdb::ScalarFunction>& set,
  std::span<const duckdb::LogicalType> arguments,
  std::span<const std::pair<duckdb::Identifier, duckdb::LogicalType>>
    named_arguments) {
  const auto& group = FindConstructorGroup(set.name.GetIdentifierName());
  const auto name = ConstructorName(group);
  const auto flat = group.FlatOptions();
  for (const auto& [argument, type] : named_arguments) {
    const bool parameter =
      absl::c_find(flat, argument.GetIdentifierName()) != flat.end() ||
      absl::c_any_of(set.functions, [&](const auto& function) {
        return function->GetSignature()
          .GetParameterIndexByName(argument)
          .IsValid();
      });
    if (!parameter) {
      ThrowUnknownOption(group, argument.GetIdentifierName());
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
    const auto info = absl::c_find(flat, argument.GetIdentifierName());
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
    if (duckdb::CastFunctionSet::Get().ImplicitCastCost(type, expected) < 0) {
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
          return argument.first.GetIdentifierName() == options[i].name;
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
  const auto& name = fn->FunctionName().GetIdentifierName();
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

bool FunctionExists(duckdb::Binder& binder,
                    const duckdb::FunctionExpression& fn) {
  return !binder.GetLookup()
            .FindFunctions({.name = fn.GetQualifiedName()}, {})
            .empty();
}

bool DictionaryExists(duckdb::Binder& binder,
                      const duckdb::FunctionExpression& fn) {
  return binder.GetLookup().Find(catalog::NameSet::Dictionaries,
                                 {.name = fn.GetQualifiedName()});
}

[[noreturn]] void ThrowUnknownStage(duckdb::Binder& binder,
                                    const duckdb::FunctionExpression& fn) {
  const auto& spelled = fn.FunctionName().GetIdentifierName();
  if (DictionaryExists(binder, fn)) {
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
  const auto closest = pg::FindClosestName(templates, spelled);
  if (closest.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("unknown stage \"", spelled, "\""));
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("unknown stage \"", spelled, "\""),
                  ERR_HINT("did you mean \"", closest, "\"?"));
}

TokenizerValue SqlCallStage(duckdb::Binder& binder,
                            const duckdb::FunctionExpression& fn) {
  std::unique_ptr<duckdb::ParsedExpression> call = fn.Copy();
  duckdb::ReferToTypes(binder, *call);
  RenameParameter(call, {});
  RejectNestedAnalyzers(fn);
  if (IsPlainCall(fn) &&
      (DictionaryExists(binder, fn) || !FunctionExists(binder, fn))) {
    ThrowUnknownStage(binder, fn);
  }
  auto& args = irs::utils::downCast<duckdb::FunctionExpression>(*call)
                 .GetArgumentsMutable();
  args.insert(
    args.begin(),
    duckdb::FunctionArgument{std::make_unique<duckdb::ColumnRefExpression>(
      duckdb::Identifier{irs::analysis::kInputColumn})});
  const auto expression = Printed(binder, *call);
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

void PrepareStage(std::unique_ptr<duckdb::ParsedExpression>& expr) {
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
    auto& args = irs::utils::downCast<duckdb::FunctionExpression>(*expr)
                   .GetArgumentsMutable();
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
    expr = std::make_unique<duckdb::CastExpression>(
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
    const auto spelled =
      Spelled(irs::utils::downCast<duckdb::ColumnRefExpression>(value));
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
      const auto& option = arg.GetName().GetIdentifierName();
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
  DictionaryBinder(duckdb::Binder& binder, std::string_view operation)
    : duckdb::ConstantBinder{binder, binder.context, std::string{operation}},
      _operation{operation} {}

 protected:
  duckdb::BindResult BindExpression(
    std::unique_ptr<duckdb::ParsedExpression>& expr, duckdb::idx_t depth,
    bool root_expression) final {
    if (expr->GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
      auto& function = irs::utils::downCast<duckdb::FunctionExpression>(*expr);
      PrepareStages(function);
      PrepareTemplateCall(function);
    }
    if (expr->GetExpressionClass() != duckdb::ExpressionClass::COLUMN_REF) {
      return duckdb::ConstantBinder::BindExpression(expr, depth,
                                                    root_expression);
    }
    const auto& ref = irs::utils::downCast<duckdb::ColumnRefExpression>(*expr);
    const auto& dictionary = binder.GetLookup().Get(
      catalog::NameSet::Dictionaries,
      {.name = duckdb::QualifiedName::FromParts(ref.ColumnNames()),
       .location = ref.GetQueryLocation()});
    auto bind = std::make_unique<TokenizerValueBindData>();
    bind->value = ValueOf(binder, dictionary, _operation);
    duckdb::BoundScalarFunction constructor{ConstructorFunction({}, nullptr)};
    constructor.SetName(dictionary.header.name);
    return duckdb::BindResult{std::make_unique<duckdb::BoundFunctionExpression>(
      std::move(constructor),
      std::vector<std::unique_ptr<duckdb::Expression>>{}, std::move(bind))};
  }

 private:
  std::string_view _operation;
};

TokenizerValue BindTokenizer(duckdb::Binder& parent,
                             std::unique_ptr<duckdb::ParsedExpression> parsed,
                             std::string_view operation) {
  duckdb::ExpressionBinder::RejectArrowLambda(*parsed);
  if (parsed->GetExpressionClass() == duckdb::ExpressionClass::LAMBDA) {
    return LambdaStage(parent,
                       irs::utils::downCast<duckdb::LambdaExpression>(*parsed));
  }
  if (IsSqlStage(*parsed)) {
    return SqlCallStage(
      parent, irs::utils::downCast<duckdb::FunctionExpression>(*parsed));
  }
  PrepareStage(parsed);
  const auto binder = duckdb::Binder::CreateBinder(parent.context, &parent);
  DictionaryBinder dictionary_binder{*binder, operation};
  auto bound = dictionary_binder.Bind(parsed);
  SDB_ASSERT(IsTokenizerType(bound->GetReturnType()) ||
             IsTokenizerList(bound->GetReturnType()));
  return TakeValueFrom(*binder, bound, operation);
}

bool NamesFile(const duckdb::FunctionArgument& argument) {
  if (argument.GetName() != pg::tokenizer_options::kStopwordsPath.name) {
    return false;
  }
  const auto& path =
    irs::utils::downCast<duckdb::ConstantExpression>(argument.GetExpression())
      .GetLiteral();
  return path.kind == duckdb::LiteralKind::STRING && !path.text.empty();
}

void StoreWords(duckdb::Binder& binder, duckdb::FunctionExpression& call) {
  const auto* group = AsTemplateCall(call);
  auto& arguments = call.GetArgumentsMutable();
  if (group != &pg::tokenizer_options::kStopwordsGroup ||
      absl::c_none_of(arguments, NamesFile)) {
    return;
  }
  const auto value_of = [&](const pg::OptionInfo& info) {
    const auto argument =
      absl::c_find_if(arguments, [&](const duckdb::FunctionArgument& a) {
        return a.GetName() == info.name;
      });
    if (argument == arguments.end()) {
      return DefaultValue(info);
    }
    duckdb::ConstantBinder constant{binder, binder.context,
                                    std::string{info.name}};
    const auto bound = constant.Bind(argument->GetExpressionMutable());
    if (bound->HasParameter()) {
      throw irs::ParameterNotResolved{};
    }
    return duckdb::ExpressionExecutor::EvaluateScalar(binder.context, *bound);
  };
  auto words = pg::StopwordsOf(value_of(pg::tokenizer_options::kStopwords),
                               value_of(pg::tokenizer_options::kStopwordsPath),
                               value_of(pg::tokenizer_options::kHex));
  arguments.clear();
  const auto add = [&](const pg::OptionInfo& info, const duckdb::Value& value) {
    arguments.emplace_back(duckdb::Identifier{info.name},
                           duckdb::ConstantExpression::FromValue(value));
  };
  add(pg::tokenizer_options::kStopwords, std::move(words.list));
  add(pg::tokenizer_options::kStopwordsPath,
      DefaultValue(pg::tokenizer_options::kStopwordsPath));
  add(pg::tokenizer_options::kHex, duckdb::Value::BOOLEAN(words.hex));
}

}  // namespace

const duckdb::LogicalType& TokenizerType() {
  static const auto type = duckdb::LogicalType::Builtin(
    duckdb::LogicalType::VARCHAR, irs::pg::kSdbTokenizer,
    std::string{kTokenizerValueTypeName});
  return type;
}

irs::analysis::TokenizerOptions OptionsOf(duckdb::Binder& binder,
                                          const catalog::Object& dictionary,
                                          std::string_view operation) {
  return ValueOf(binder, dictionary, operation).options;
}

CompiledStages CompileStages(duckdb::Binder& binder,
                             std::unique_ptr<duckdb::ParsedExpression> stages,
                             std::string_view operation) {
  auto value = BindTokenizer(binder, std::move(stages), operation);
  return {.options = std::move(value.options),
          .definition = std::move(value.full_definition)};
}

std::shared_ptr<const duckdb::ParsedExpression> ParseStages(
  duckdb::Binder& binder, std::string_view definition) {
  auto stages =
    duckdb::Parser::GetBuiltinParser().ParseSingleExpression(definition);
  duckdb::ReferToTypes(binder, *stages);
  catalog::VisitTree(
    *stages,
    {
      .expression =
        [&](duckdb::ParsedExpression& node) {
          if (node.GetExpressionClass() == duckdb::ExpressionClass::FUNCTION) {
            StoreWords(binder,
                       irs::utils::downCast<duckdb::FunctionExpression>(node));
          }
        },
      .relation = [](std::unique_ptr<duckdb::TableRef>&) {},
      .query = [](duckdb::QueryNode&) {},
    });
  return stages;
}

irs::analysis::BoundTokenizerOptions BindOptions(
  duckdb::ClientContext& context, irs::analysis::TokenizerOptions options,
  const duckdb::LogicalType& input) {
  irs::analysis::BindContext bind_ctx{
    .client = context,
    .row_alone = ComputedFromRowAlone,
  };
  return irs::analysis::BindConfig(std::move(options), input, bind_ctx);
}

std::shared_ptr<irs::analysis::TokenizerPool> BindDictionaryForCall(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::Object& dictionary, const duckdb::LogicalType& input) {
  auto pool = pg::PoolOf(context, dictionary, input);
  if (irs::analysis::RunsSql(pool->Config())) {
    fn.SetFallible();
  }
  return pool;
}

std::unique_ptr<duckdb::FunctionData> BindDictionaryLexize(
  duckdb::ClientContext& context, duckdb::BoundScalarFunction& fn,
  const catalog::Object& dictionary) {
  return ApplyLexizePool(
    fn,
    BindDictionaryForCall(context, fn, dictionary,
                          irs::analysis::ElementType(fn.GetArguments()[1])),
    true);
}

std::unique_ptr<duckdb::FunctionData> DeserializeLexize(
  duckdb::Deserializer& deserializer, duckdb::BoundScalarFunction& fn) {
  const auto needs_context =
    deserializer.ReadProperty<bool>(100, "needs_context");
  auto bound =
    FromPoolKey(deserializer.ReadProperty<std::string>(101, "tokenizer"));
  if (irs::analysis::RunsSql(bound)) {
    fn.SetFallible();
  }
  return ApplyLexizePool(fn, search::PoolOf(std::move(bound)), needs_context);
}

duckdb::ScalarFunction MakeTokenizerLexize(duckdb::LogicalType tokenizer) {
  duckdb::ScalarFunction fn{
    {std::move(tokenizer), duckdb::LogicalType::ANY},
    duckdb::LogicalType::LIST(duckdb::LogicalType::ANY),
    TokenizeValues<1>,
    BindTokenizerLexize,
    nullptr,
    InitLocalState,
  };
  fn.SetDeserializeCallback(DeserializeLexize);
  fn.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  fn.GetSignature().SetTypeScoped();
  return fn;
}

void RegisterTokenizerFunctions(duckdb::BuiltinFunctions& loader) {
  loader.AddType(kTokenizerValueTypeName, TokenizerType(),
                 irs::pg::kSdbTokenizer);
  const auto& lambda = duckdb::FunctionSignature::LambdaSourceType();
  for (const auto& type : {TokenizerType(), lambda}) {
    loader.AddCastFunction(duckdb::LogicalType::LIST(type), TokenizerType(),
                           duckdb::BoundCastInfo{CastTokenizerList}, 1);
    loader.AddCastFunction(
      type, duckdb::LogicalType::VARCHAR,
      duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, -1);
  }
  loader.AddCastFunction(
    lambda, TokenizerType(),
    duckdb::BoundCastInfo{duckdb::DefaultCasts::ReinterpretCast}, 1);
  loader.AddCombineTypesRule(duckdb::CombineTypesRule{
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
    loader.AddFunction(std::move(set));
  }
  {
    const auto& keyword = pg::tokenizer_options::kKeywordGroup;
    duckdb::ScalarFunctionSet set{duckdb::Identifier{keyword.name}};
    set.AddFunction(MakeConstructor(keyword));
    set.no_match_error = ThrowUnmatchedCall;
    loader.AddFunction(std::move(set));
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
                                     duckdb::LogicalType::ANY));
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
    loader.AddFunction(std::move(set));
  }
}

}  // namespace sdb::connector
