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

#include "connector/functions/json.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <simdjson.h>

#include <array>
#include <functional>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/json_document.hpp>
#include <iresearch/common/json_parser_buffers.hpp>
#include <iresearch/common/json_raw_reader.hpp>
#include <iresearch/common/serializer/deserializer.hpp>
#include <iresearch/common/serializer/serializer.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/execution/expression_executor_state.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/function/table_function.hpp>
#include <iresearch/json/json_functions.hpp>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/pg/types/json.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/containers/flat_hash_map.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/system_compiler.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sdb::connector {
namespace {

namespace ondemand = simdjson::ondemand;
using duckdb::JSONPathOutput;

simdjson::error_code TokenOf(ondemand::value& value, std::string_view& token) {
  token = duckdb::TrimJSONToken(value.raw_json_token());
  return simdjson::SUCCESS;
}

simdjson::error_code TokenOf(ondemand::document& doc, std::string_view& token) {
  if (const auto error = doc.raw_json_token().get(token)) {
    return error;
  }
  token = duckdb::TrimJSONToken(token);
  return simdjson::SUCCESS;
}

template<typename T>
simdjson::error_code TypeOf(T& value, ondemand::json_type& type) {
  if (const auto error = value.type().get(type)) {
    return error;
  }
  if (type != ondemand::json_type::null &&
      type != ondemand::json_type::unknown) {
    return simdjson::SUCCESS;
  }
  std::string_view token;
  if (const auto error = TokenOf(value, token)) {
    return error;
  }
  double special;
  if (duckdb::ParseJSONInfOrNan(token, special)) {
    type = ondemand::json_type::number;
  }
  return simdjson::SUCCESS;
}

template<typename Read>
void ReadJson(duckdb::JSONTreeParser& parser, std::string_view json,
              Read&& read) {
  duckdb::JSONParseError error;
  if (!duckdb::JSONReader::Read(parser, json.data(), json.size(), error,
                                std::forward<Read>(read))) {
    irs::pg::ThrowInvalidJson(error.message);
  }
}

[[noreturn]] void ThrowNulText() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNTRANSLATABLE_CHARACTER),
                  ERR_MSG("unsupported Unicode escape sequence"),
                  ERR_DETAIL("\\u0000 cannot be converted to text."));
}

template<JSONPathOutput Output>
void MatchJson(
  duckdb::JSONTreeParser& parser, std::string_view json,
  const duckdb::JSONPathTree& tree,
  duckdb::JSONPathMatches<typename duckdb::JSONPathValue<Output>::T>& matches) {
  duckdb::JSONParseError error;
  if (!parser.MatchPaths<Output>(json.data(), json.size(), tree, matches,
                                 error)) {
    irs::pg::ThrowInvalidJson(error.message);
  }
  if (matches.nul) {
    ThrowNulText();
  }
}

duckdb::JSONPathTree MakeTree(std::vector<duckdb::JSONPathStep> steps) {
  duckdb::JSONPathTree tree;
  tree.Add(steps, 0);
  return tree;
}

const duckdb::JSONPathTree& RootTree() {
  static const auto kTree = MakeTree({});
  return kTree;
}

const duckdb::JSONPathTree& WildcardTree(duckdb::JSONPathStepType type) {
  static const auto kElements = MakeTree(
    {duckdb::JSONPathStep::Wildcard(duckdb::JSONPathStepType::ELEMENTS)});
  static const auto kMembers = MakeTree(
    {duckdb::JSONPathStep::Wildcard(duckdb::JSONPathStepType::MEMBERS)});
  return type == duckdb::JSONPathStepType::ELEMENTS ? kElements : kMembers;
}

std::string_view CheckText(std::string_view text) {
  if (text.contains('\0')) {
    ThrowNulText();
  }
  return text;
}

void SetString(duckdb::Vector& vector, duckdb::idx_t row,
               std::string_view text) {
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vector)[row] =
    duckdb::StringVector::AddString(vector, text);
}

void JsonInFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                    duckdb::Vector& result) {
  duckdb::JSONTreeParser parser{duckdb::JSON_TYPE_READ_FLAGS};
  duckdb::UnifiedVectorFormat input;
  args.data[0].ToUnifiedFormat(input);
  const auto* values =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input);
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto index = input.sel->get_index(row);
    if (!input.validity.RowIsValid(index)) {
      continue;
    }
    irs::pg::ValidateJson(parser, values[index].AsView());
  }
  result.Reinterpret(args.data[0]);
}

enum class PathArgs : uint8_t {
  Index,
  Key,
  List,
  Variadic,
};

duckdb::LogicalType PathType(PathArgs args) {
  switch (args) {
    case PathArgs::Index:
      return duckdb::LogicalType::BIGINT;
    case PathArgs::List:
      return duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
    default:
      return duckdb::LogicalType::VARCHAR;
  }
}

struct PathStep {
  bool operator==(const PathStep&) const = default;

  PathArgs args;
  duckdb::Value value;
};

struct PgPathData final : duckdb::FunctionData {
  PgPathData(std::vector<PathStep> steps_p, bool constant_p)
    : steps{std::move(steps_p)}, constant{constant_p} {
    if (constant) {
      null = !Compile();
      tree = &path.Tree();
    }
  }

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<PgPathData>(steps, constant);
  }

  bool Equals(const duckdb::FunctionData& other_p) const final {
    const auto& other = irs::utils::downCast<PgPathData>(other_p);
    return constant == other.constant && steps == other.steps;
  }

  bool Compile() {
    for (const auto& [args, value] : steps) {
      if (value.IsNull()) {
        return false;
      }
      switch (args) {
        case PathArgs::Index:
          path.Index(value.GetValue<int64_t>());
          break;
        case PathArgs::Key:
          path.Key(duckdb::StringValue::Get(value));
          break;
        case PathArgs::List:
          for (const auto& child : duckdb::ListValue::GetChildren(value)) {
            if (child.IsNull()) {
              return false;
            }
            path.Segment(duckdb::StringValue::Get(child));
          }
          break;
        case PathArgs::Variadic:
          path.Segment(duckdb::StringValue::Get(value));
          break;
      }
    }
    return true;
  }

  std::vector<PathStep> steps;
  bool constant;
  bool null = false;
  PgJsonPath path;
  const duckdb::JSONPathTree* tree = nullptr;
};

template<PathArgs Args>
std::unique_ptr<duckdb::FunctionData> JsonExtractBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto& arguments = input.GetArguments();
  std::vector<PathStep> steps;
  steps.reserve(arguments.size() - 1);
  for (duckdb::idx_t i = 1; i < arguments.size(); ++i) {
    auto value = input.TryGetConstant(i);
    if (!value) {
      return std::make_unique<PgPathData>(std::vector<PathStep>{}, false);
    }
    steps.emplace_back(Args, value->DefaultCastAs(PathType(Args)));
  }
  return std::make_unique<PgPathData>(std::move(steps), true);
}

bool ValidatingCast(const duckdb::Expression& expr) {
  if (!duckdb::BoundCastExpression::IsCast(expr)) {
    return false;
  }
  const auto& cast =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  return !duckdb::BoundCastExpression::IsDefaultCast(cast) &&
         duckdb::BoundCastExpression::Child(cast).GetReturnType() ==
           duckdb::LogicalType::VARCHAR;
}

duckdb::JSONReadFlags ReadFlags(bool validated) {
  return validated
           ? duckdb::JSON_TYPE_READ_FLAGS | duckdb::JSONReadFlags::VALIDATED
           : duckdb::JSON_TYPE_READ_FLAGS;
}

struct JsonFunctionState final : duckdb::FunctionLocalState {
  JsonFunctionState(duckdb::Allocator& allocator, duckdb::JSONReadFlags flags)
    : parser{flags, allocator},
      results{std::make_shared<duckdb::ArenaAllocator>(allocator)} {
    texts.arena = results.get();
    types.arena = results.get();
  }

  static std::unique_ptr<duckdb::FunctionLocalState> Init(
    duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression& expr,
    duckdb::FunctionData*) {
    return std::make_unique<JsonFunctionState>(
      duckdb::BufferAllocator::Get(state.GetContext()),
      ReadFlags(ValidatingCast(*expr.GetChildren()[0])));
  }

  static JsonFunctionState& Get(duckdb::ExpressionState& state) {
    return irs::utils::downCast<JsonFunctionState>(
      *duckdb::ExecuteFunctionState::GetFunctionState(state));
  }

  duckdb::ArenaAllocator& Results(duckdb::Vector& vector) {
    results->Reset();
    duckdb::StringVector::AddAuxiliaryData(
      vector,
      std::make_unique<duckdb::SharedDataHolder<duckdb::ArenaAllocator>>(
        results));
    return *results;
  }

  duckdb::JSONTreeParser parser;
  std::shared_ptr<duckdb::ArenaAllocator> results;
  duckdb::JSONStringWriter writer{
    duckdb::JSONWriteFlags::ALLOW_INVALID_UNICODE};
  PgJsonPath path;
  duckdb::JSONPathMatches<duckdb::string_t> texts;
  duckdb::JSONPathMatches<duckdb::JSONValueType> types;
};

template<PathArgs Args>
const duckdb::JSONPathTree* CompileRow(
  PgJsonPath& path, const duckdb::UnifiedVectorFormat* inputs,
  duckdb::idx_t columns, const duckdb::UnifiedVectorFormat& segments,
  duckdb::idx_t row) {
  path.Clear();
  for (duckdb::idx_t c = 1; c < columns; ++c) {
    const auto& input = inputs[c];
    const auto index = input.sel->get_index(row);
    if (!input.validity.RowIsValid(index)) {
      return nullptr;
    }
    if constexpr (Args == PathArgs::Index) {
      path.Index(duckdb::UnifiedVectorFormat::GetData<int64_t>(input)[index]);
    } else if constexpr (Args == PathArgs::List) {
      const auto& entry =
        duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(
          input)[index];
      const auto* texts =
        duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(segments);
      for (duckdb::idx_t i = 0; i < entry.length; ++i) {
        const auto segment = segments.sel->get_index(entry.offset + i);
        if (!segments.validity.RowIsValid(segment)) {
          return nullptr;
        }
        path.Segment(texts[segment].AsView());
      }
    } else {
      const auto text =
        duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(input)[index]
          .AsView();
      if constexpr (Args == PathArgs::Key) {
        path.Key(text);
      } else {
        path.Segment(text);
      }
    }
  }
  return &path.Tree();
}

template<JSONPathOutput Output, PathArgs Args>
void JsonExtractFunction(duckdb::DataChunk& args,
                         duckdb::ExpressionState& state,
                         duckdb::Vector& result) {
  auto& local = JsonFunctionState::Get(state);
  const auto& bind = irs::utils::downCast<PgPathData>(
    *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
       .BindInfo());
  auto& matches = local.texts;
  local.Results(result);
  const auto count = args.size();
  const auto inputs = args.ToUnifiedFormat();
  duckdb::UnifiedVectorFormat segments;
  if constexpr (Args == PathArgs::List) {
    if (!bind.constant) {
      duckdb::ListVector::GetChild(args.data[1]).ToUnifiedFormat(segments);
    }
  }
  const auto* jsons =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(inputs[0]);
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto index = inputs[0].sel->get_index(row);
    const auto* tree =
      !inputs[0].validity.RowIsValid(index) || bind.null ? nullptr
      : bind.constant ? bind.tree
                      : CompileRow<Args>(local.path, inputs.get(),
                                         args.ColumnCount(), segments, row);
    if (!tree) {
      validity.SetInvalid(row);
      continue;
    }
    MatchJson<Output>(local.parser, jsons[index].AsView(), *tree, matches);
    if (matches.found[0]) {
      data[row] = matches.values[0];
    } else {
      validity.SetInvalid(row);
    }
  }
}

void SerializePath(duckdb::Serializer& serializer,
                   const duckdb::optional_ptr<duckdb::FunctionData> bind_data,
                   const duckdb::BoundScalarFunction&) {
  const auto& path = irs::utils::downCast<PgPathData>(*bind_data);
  serializer.WriteProperty(200, "constant", path.constant);
  serializer.WriteList(201, "steps", path.steps.size(),
                       [&](duckdb::Serializer::List& list, duckdb::idx_t i) {
                         list.WriteObject([&](duckdb::Serializer& step) {
                           step.WriteProperty(1, "args", path.steps[i].args);
                           step.WriteProperty(2, "value", path.steps[i].value);
                         });
                       });
}

std::unique_ptr<duckdb::FunctionData> DeserializePath(
  duckdb::Deserializer& deserializer, duckdb::BoundScalarFunction&) {
  const auto constant = deserializer.ReadProperty<bool>(200, "constant");
  std::vector<PathStep> steps;
  deserializer.ReadList(
    201, "steps", [&](duckdb::Deserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::Deserializer& step) {
        const auto args = step.ReadProperty<PathArgs>(1, "args");
        steps.emplace_back(args, step.ReadProperty<duckdb::Value>(2, "value"));
      });
    });
  return std::make_unique<PgPathData>(std::move(steps), constant);
}

std::unique_ptr<duckdb::Expression> MergePaths(
  duckdb::BoundFunctionExpression& extract);

template<JSONPathOutput Output, PathArgs Args>
duckdb::ScalarFunction MakeExtractFunction(
  std::string_view name, std::vector<duckdb::LogicalType> arguments,
  bool special_nulls = true) {
  duckdb::ScalarFunction function{duckdb::Identifier{name},
                                  std::move(arguments),
                                  Output == JSONPathOutput::JSON_RAW
                                    ? duckdb::LogicalType::JSON()
                                    : duckdb::LogicalType::VARCHAR,
                                  JsonExtractFunction<Output, Args>,
                                  JsonExtractBind<Args>,
                                  nullptr,
                                  JsonFunctionState::Init};
  if (special_nulls) {
    function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
  }
  function.SetExecutionRewriteCallback(MergePaths);
  function.SetSerializeCallback(SerializePath);
  function.SetDeserializeCallback(DeserializePath);
  return function;
}

std::string_view ExtractName(PathArgs args, bool text) {
  switch (args) {
    case PathArgs::Index:
    case PathArgs::Key:
      return text ? "->>" : "json_extract";
    case PathArgs::List:
      return text ? "pg_json_extract_path_text" : "pg_json_extract_path";
    case PathArgs::Variadic:
      return text ? "json_extract_path_text" : "json_extract_path";
  }
}

std::unique_ptr<duckdb::ParsedExpression> UnbindPaths(
  duckdb::FunctionUnbindInput& input) {
  const auto& steps =
    irs::utils::downCast<PgPathData>(*input.expression.BindInfo()).steps;
  const bool text = !input.expression.GetReturnType().IsJSONType();
  auto result = std::move(input.children[0]);
  for (size_t i = 0; i < steps.size(); ++i) {
    std::vector<std::unique_ptr<duckdb::ParsedExpression>> arguments;
    arguments.push_back(std::move(result));
    arguments.push_back(std::move(input.children[i + 1]));
    result = duckdb::FunctionExpression::Builtin(
      duckdb::Identifier{
        ExtractName(steps[i].args, text && i + 1 == steps.size())},
      std::move(arguments));
  }
  return result;
}

const PgPathData* ConstantPath(const duckdb::BoundFunctionExpression& extract) {
  if (extract.Function().GetExecutionRewriteCallback() != MergePaths) {
    return nullptr;
  }
  const auto& path = irs::utils::downCast<PgPathData>(*extract.BindInfo());
  return path.constant && !path.null ? &path : nullptr;
}

std::unique_ptr<duckdb::Expression> MergePaths(
  duckdb::BoundFunctionExpression& extract) {
  std::vector<duckdb::BoundFunctionExpression*> calls;
  for (auto* call = &extract; ConstantPath(*call);) {
    calls.push_back(call);
    auto& document = *call->GetChildrenMutable()[0];
    if (document.GetExpressionClass() !=
          duckdb::ExpressionClass::BOUND_FUNCTION ||
        !document.GetReturnType().IsJSONType()) {
      break;
    }
    call = &irs::utils::downCast<duckdb::BoundFunctionExpression>(document);
  }
  if (calls.size() < 2) {
    return nullptr;
  }
  std::vector<PathStep> steps;
  std::vector<std::unique_ptr<duckdb::Expression>> arguments;
  arguments.push_back(std::move(calls.back()->GetChildrenMutable()[0]));
  for (auto* call : calls | std::views::reverse) {
    absl::c_copy(ConstantPath(*call)->steps, std::back_inserter(steps));
    absl::c_move(std::span{call->GetChildrenMutable()}.subspan(1),
                 std::back_inserter(arguments));
  }
  std::vector<duckdb::LogicalType> types;
  absl::c_transform(
    arguments, std::back_inserter(types),
    [](const auto& argument) { return argument->GetReturnType(); });
  auto function =
    extract.GetReturnType().IsJSONType()
      ? MakeExtractFunction<JSONPathOutput::JSON_RAW, PathArgs::Variadic>(
          "json_extract_path", std::move(types))
      : MakeExtractFunction<JSONPathOutput::TEXT_RAW, PathArgs::Variadic>(
          "json_extract_path_text", std::move(types));
  function.SetUnbindCallback(UnbindPaths);
  return std::make_unique<duckdb::BoundFunctionExpression>(
    duckdb::BoundScalarFunction{function}, std::move(arguments),
    std::make_unique<PgPathData>(std::move(steps), true));
}

std::string_view PgTypeName(duckdb::JSONValueType type) {
  switch (type) {
    case duckdb::JSONValueType::OBJECT:
      return "object";
    case duckdb::JSONValueType::ARRAY:
      return "array";
    case duckdb::JSONValueType::STRING:
      return "string";
    case duckdb::JSONValueType::BOOLEAN:
      return "boolean";
    case duckdb::JSONValueType::JSON_NULL:
      return "null";
    default:
      return "number";
  }
}

void JsonTypeofFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  auto& local = JsonFunctionState::Get(state);
  duckdb::UnaryExecutor::Execute<duckdb::string_t, duckdb::string_t>(
    args.data[0], result, args.size(), [&](duckdb::string_t input) {
      MatchJson<JSONPathOutput::TYPE>(local.parser, input.AsView(), RootTree(),
                                      local.types);
      const auto name = PgTypeName(local.types.values[0]);
      return duckdb::string_t{name.data(), static_cast<uint32_t>(name.size())};
    });
}

enum class JsonKind : uint8_t {
  Null,
  String,
  Number,
  Boolean,
  Array,
  Object,
};

struct JsonValue {
  JsonKind kind;
  std::string_view text;
};

template<typename T>
simdjson::error_code KindOf(T& value, JsonKind& kind) {
  ondemand::json_type type;
  if (const auto error = TypeOf(value, type)) {
    return error;
  }
  switch (type) {
    case ondemand::json_type::array:
      kind = JsonKind::Array;
      return simdjson::SUCCESS;
    case ondemand::json_type::object:
      kind = JsonKind::Object;
      return simdjson::SUCCESS;
    case ondemand::json_type::number:
      kind = JsonKind::Number;
      return simdjson::SUCCESS;
    case ondemand::json_type::string:
      kind = JsonKind::String;
      return simdjson::SUCCESS;
    case ondemand::json_type::boolean:
      kind = JsonKind::Boolean;
      return simdjson::SUCCESS;
    case ondemand::json_type::null:
      kind = JsonKind::Null;
      return simdjson::SUCCESS;
    case ondemand::json_type::unknown:
      return simdjson::TAPE_ERROR;
  }
  SDB_UNREACHABLE();
}

simdjson::error_code ReadValue(const duckdb::JSONSource& source,
                               ondemand::value value, bool unescape,
                               JsonValue& out) {
  if (const auto error = KindOf(value, out.kind)) {
    return error;
  }
  std::string_view text;
  if (unescape && out.kind == JsonKind::String) {
    if (const auto error = value.get_string().get(text)) {
      return error;
    }
    out.text = CheckText(text);
    return simdjson::SUCCESS;
  }
  if (const auto error = value.raw_json().get(text)) {
    return error;
  }
  out.text = source.Original(absl::StripTrailingAsciiWhitespace(text));
  return simdjson::SUCCESS;
}

enum class JsonSetFunction : uint8_t {
  ArrayElements,
  ArrayElementsText,
  EachText,
  ObjectKeys,
};

struct JsonSetData final : duckdb::FunctionData {
  explicit JsonSetData(bool validated_p) : validated{validated_p} {}

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<JsonSetData>(validated);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return validated == irs::utils::downCast<JsonSetData>(other).validated;
  }

  bool validated;
};

struct JsonSetState final : duckdb::LocalTableFunctionState {
  JsonSetState(duckdb::Allocator& allocator, duckdb::JSONReadFlags flags)
    : parser{flags, allocator},
      arena{allocator},
      keys{duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR)} {
    values.arena = &arena;
    values.borrowed = true;
    names.arena = &arena;
    names.borrowed = true;
    names.keys = &keys;
  }

  duckdb::JSONTreeParser parser;
  duckdb::ArenaAllocator arena;
  duckdb::Vector keys;
  duckdb::JSONPathMatches<duckdb::string_t> values;
  duckdb::JSONPathMatches<duckdb::list_entry_t> names;
  std::string_view json;
  duckdb::idx_t items = 0;
  duckdb::idx_t next_item = 0;
  duckdb::idx_t next_row = 0;
};

class JsonSetColumn {
 public:
  explicit JsonSetColumn(duckdb::Vector& vector)
    : _vector{vector},
      _data{duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vector)},
      _validity{duckdb::FlatVector::ValidityMutable(vector)} {}

  void Set(duckdb::idx_t row, duckdb::string_t text, std::string_view json) {
    if (!text.IsInlined()) {
      const auto* begin = text.GetData();
      if (std::less_equal<>{}(json.data(), begin) &&
          std::less_equal<>{}(begin + text.GetSize(),
                              json.data() + json.size())) {
        _borrowed = true;
      } else {
        text = duckdb::StringVector::CopyString(_vector, text);
      }
    }
    _data[row] = text;
  }

  void SetNull(duckdb::idx_t row) { _validity.SetInvalid(row); }

  void Finish(const duckdb::Vector& input) {
    if (_borrowed) {
      duckdb::StringVector::AddHeapReference(_vector, input);
    }
  }

 private:
  duckdb::Vector& _vector;
  duckdb::string_t* _data;
  duckdb::ValidityMask& _validity;
  bool _borrowed = false;
};

template<JsonSetFunction Function>
void ExtractItems(JsonSetState& state, std::string_view json) {
  state.arena.Reset();
  if constexpr (Function == JsonSetFunction::ArrayElements ||
                Function == JsonSetFunction::ArrayElementsText) {
    constexpr auto kOutput = Function == JsonSetFunction::ArrayElements
                               ? JSONPathOutput::JSON_RAW
                               : JSONPathOutput::TEXT_RAW;
    constexpr std::string_view kName =
      Function == JsonSetFunction::ArrayElements ? "json_array_elements"
                                                 : "json_array_elements_text";
    MatchJson<kOutput>(state.parser, json,
                       WildcardTree(duckdb::JSONPathStepType::ELEMENTS),
                       state.values);
    if (state.values.root == duckdb::JSONValueType::OBJECT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("cannot call ", kName, " on a non-array"));
    }
    if (state.values.root != duckdb::JSONValueType::ARRAY) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("cannot call ", kName, " on a scalar"));
    }
    state.items = state.values.item_count;
    return;
  }
  if constexpr (Function == JsonSetFunction::EachText) {
    state.values.named = true;
    MatchJson<JSONPathOutput::TEXT_RAW>(
      state.parser, json, WildcardTree(duckdb::JSONPathStepType::MEMBERS),
      state.values);
    if (state.values.root == duckdb::JSONValueType::ARRAY) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("cannot deconstruct an array as an object"));
    }
    if (state.values.root != duckdb::JSONValueType::OBJECT) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("cannot deconstruct a scalar"));
    }
    state.items = state.values.item_count;
    return;
  }
  duckdb::ListVector::SetListSize(state.keys, 0);
  state.names.key_rows = 0;
  state.names.key_expected = 1;
  MatchJson<JSONPathOutput::KEYS>(state.parser, json, RootTree(), state.names);
  if (state.names.root == duckdb::JSONValueType::ARRAY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("cannot call json_object_keys on an array"));
  }
  if (state.names.root != duckdb::JSONValueType::OBJECT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("cannot call json_object_keys on a scalar"));
  }
  state.items = state.names.values[0].length;
}

template<JsonSetFunction Function>
auto MakeJsonSetColumns(duckdb::DataChunk& output) {
  if constexpr (Function == JsonSetFunction::EachText) {
    return std::array{JsonSetColumn{output.data[0]},
                      JsonSetColumn{output.data[1]}};
  } else {
    return std::array{JsonSetColumn{output.data[0]}};
  }
}

template<JsonSetFunction Function>
void EmitItem(const JsonSetState& state, duckdb::idx_t item,
              std::span<JsonSetColumn> columns, duckdb::idx_t row) {
  if constexpr (Function == JsonSetFunction::ObjectKeys) {
    columns[0].Set(row,
                   duckdb::FlatVector::GetData<duckdb::string_t>(
                     duckdb::ListVector::GetChild(state.keys))[item],
                   state.json);
  } else {
    if constexpr (Function == JsonSetFunction::EachText) {
      columns[0].Set(row, state.values.names[item], state.json);
    }
    auto& column = columns.back();
    if (state.values.valid[item]) {
      column.Set(row, state.values.items[item], state.json);
    } else {
      column.SetNull(row);
    }
  }
}

bool ValidatedInput(const duckdb::TableFunctionBindInput& input) {
  if (!input.input_plan || !*input.input_plan) {
    return false;
  }
  const auto& plan = **input.input_plan;
  SDB_ASSERT(plan.type == duckdb::LogicalOperatorType::LOGICAL_PROJECTION);
  const auto& argument = *plan.expressions[0];
  return !argument.GetReturnType().IsJSONType() || ValidatingCast(argument);
}

template<JsonSetFunction Function>
std::unique_ptr<duckdb::FunctionData> JsonSetBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  if constexpr (Function == JsonSetFunction::ArrayElements) {
    names.emplace_back("value");
    return_types.push_back(duckdb::LogicalType::JSON());
  } else if constexpr (Function == JsonSetFunction::ArrayElementsText) {
    names.emplace_back("value");
    return_types.push_back(duckdb::LogicalType::VARCHAR);
  } else if constexpr (Function == JsonSetFunction::EachText) {
    names.emplace_back("key");
    return_types.push_back(duckdb::LogicalType::VARCHAR);
    names.emplace_back("value");
    return_types.push_back(duckdb::LogicalType::VARCHAR);
  } else {
    names.emplace_back("json_object_keys");
    return_types.push_back(duckdb::LogicalType::VARCHAR);
  }
  return std::make_unique<JsonSetData>(ValidatedInput(input));
}

std::unique_ptr<duckdb::LocalTableFunctionState> InitJsonSetState(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState*) {
  return std::make_unique<JsonSetState>(
    duckdb::BufferAllocator::Get(context.client),
    ReadFlags(irs::utils::downCast<JsonSetData>(*input.bind_data).validated));
}

template<JsonSetFunction Function>
duckdb::OperatorResultType JsonSetFunctionImpl(duckdb::ExecutionContext&,
                                               duckdb::TableFunctionInput& data,
                                               duckdb::DataChunk& input,
                                               duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<JsonSetState>(*data.local_state);
  duckdb::UnifiedVectorFormat json;
  input.data[0].ToUnifiedFormat(json);
  const auto* jsons =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(json);
  auto columns = MakeJsonSetColumns<Function>(output);
  duckdb::idx_t count = 0;
  while (count < STANDARD_VECTOR_SIZE) {
    if (state.next_item < state.items) {
      EmitItem<Function>(state, state.next_item++, columns, count++);
      continue;
    }
    if (state.next_row == input.size()) {
      break;
    }
    const auto row = json.sel->get_index(state.next_row++);
    state.items = 0;
    state.next_item = 0;
    if (json.validity.RowIsValid(row)) {
      state.json = jsons[row].AsView();
      ExtractItems<Function>(state, state.json);
    }
  }
  for (auto& column : columns) {
    column.Finish(input.data[0]);
  }
  output.SetChildCardinality(count);
  if (count == 0) {
    state.next_row = 0;
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }
  return duckdb::OperatorResultType::HAVE_MORE_OUTPUT;
}

template<JsonSetFunction Function>
duckdb::TableFunction MakeJsonSetFunction(
  std::string_view name, duckdb::TableFunctionReturnType return_type) {
  duckdb::TableFunction function{duckdb::Identifier{name},
                                 {duckdb::LogicalType::JSON()},
                                 nullptr,
                                 JsonSetBind<Function>,
                                 nullptr,
                                 InitJsonSetState};
  function.in_out_function = JsonSetFunctionImpl<Function>;
  function.return_type = return_type;
  return function;
}

enum class FieldKind : uint8_t {
  Text,
  Json,
  Cast,
  List,
  Struct,
};

FieldKind KindOfField(const duckdb::LogicalType& type) {
  if (type.IsDomain()) {
    return FieldKind::Cast;
  }
  if (type.IsJSONType()) {
    return FieldKind::Json;
  }
  if (type == duckdb::LogicalType::VARCHAR) {
    return FieldKind::Text;
  }
  if (type.id() == duckdb::LogicalTypeId::LIST) {
    return FieldKind::List;
  }
  if (type.id() == duckdb::LogicalTypeId::STRUCT) {
    return FieldKind::Struct;
  }
  return FieldKind::Cast;
}

struct RecordField {
  std::string name;
  duckdb::LogicalType type;
  FieldKind kind;

  bool operator==(const RecordField&) const = default;
};

class RecordLayout {
 public:
  explicit RecordLayout(
    std::span<const std::pair<duckdb::Identifier, duckdb::LogicalType>>
      columns) {
    _fields.reserve(columns.size());
    for (const auto& [name, type] : columns) {
      _positions.try_emplace(name.GetIdentifierName(), _fields.size());
      _fields.emplace_back(name.GetIdentifierName(), type, KindOfField(type));
    }
  }

  std::span<const RecordField> Fields() const { return _fields; }

  simdjson::error_code Scan(const duckdb::JSONSource& source,
                            ondemand::object object,
                            std::span<std::optional<JsonValue>> record) const {
    for (auto field_result : object) {
      ondemand::field field;
      if (const auto error = std::move(field_result).get(field)) {
        return error;
      }
      std::string_view key;
      if (const auto error = field.unescaped_key().get(key)) {
        return error;
      }
      if (const auto it = _positions.find(CheckText(key));
          it != _positions.end()) {
        JsonValue value;
        if (const auto error = ReadValue(source, field.value(), true, value)) {
          return error;
        }
        record[it->second] = value;
      }
    }
    return simdjson::SUCCESS;
  }

  bool operator==(const RecordLayout& other) const {
    return _fields == other._fields;
  }

 private:
  std::vector<RecordField> _fields;
  irs::containers::FlatHashMap<std::string, size_t> _positions;
};

struct JsonRecordBindData final : duckdb::FunctionData {
  explicit JsonRecordBindData(RecordLayout layout)
    : layout{std::move(layout)} {}

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<JsonRecordBindData>(layout);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return layout == irs::utils::downCast<JsonRecordBindData>(other).layout;
  }

  RecordLayout layout;
};

[[noreturn]] void ThrowCompositeMismatch(JsonKind kind) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("cannot call populate_composite on ",
                          kind == JsonKind::Array ? "an array" : "a scalar"));
}

[[noreturn]] void ThrowExpectedArray(std::string_view key) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("expected JSON array"),
                  ERR_HINT("See the value of key \"", key, "\"."));
}

struct BaseField {
  duckdb::idx_t row;
  size_t field;
  duckdb::sel_t base_row;
};

struct TextField {
  duckdb::Vector* target;
  duckdb::idx_t row;
  duckdb::Value value;
};

struct NestedNode {
  duckdb::LogicalType type;
  FieldKind kind;
  std::vector<size_t> children;
  duckdb::Vector* target = nullptr;
  std::unique_ptr<duckdb::Vector> stage;
  duckdb::idx_t stage_capacity = 0;
  duckdb::idx_t size = 0;
  std::vector<uint8_t> found;
};

class RecordWriter {
 public:
  RecordWriter(duckdb::ClientContext& context, const RecordLayout& layout)
    : _context{context},
      _layout{layout},
      _nested{duckdb::JSON_TYPE_READ_FLAGS,
              duckdb::BufferAllocator::Get(context)} {
    const auto fields = _layout.Fields();
    std::vector<duckdb::LogicalType> types(fields.size(),
                                           duckdb::LogicalType::VARCHAR);
    std::vector<bool> staged;
    _field_nodes.reserve(fields.size());
    staged.reserve(fields.size());
    for (const auto& field : fields) {
      staged.push_back(field.kind == FieldKind::Cast);
      _field_nodes.push_back(field.kind == FieldKind::List ||
                                 field.kind == FieldKind::Struct
                               ? PlanNode(field.type)
                               : kNoNode);
    }
    _staging.Initialize(context, types, staged);
  }

  void Reset(std::span<duckdb::Vector> targets) {
    _staging.Reset();
    _base_fields.clear();
    _text_fields.clear();
    for (size_t i = 0; i < _field_nodes.size(); ++i) {
      if (_field_nodes[i] != kNoNode) {
        BindNode(_field_nodes[i], targets[i]);
      }
    }
  }

  void Write(std::span<const std::optional<JsonValue>> record,
             const duckdb::Vector& base, duckdb::idx_t base_row,
             std::span<duckdb::Vector> targets, duckdb::idx_t row) {
    const auto fields = _layout.Fields();
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto& field = fields[i];
      const auto& value = record[i];
      auto& target =
        field.kind == FieldKind::Cast ? _staging.data[i] : targets[i];
      if (!value || value->kind == JsonKind::Null) {
        if (!value && !duckdb::FlatVector::IsNull(base, base_row) &&
            !duckdb::FlatVector::IsNull(
              duckdb::StructVector::GetEntries(base)[i], base_row)) {
          duckdb::FlatVector::SetNull(target, row,
                                      field.kind == FieldKind::Cast);
          _base_fields.emplace_back(row, i,
                                    static_cast<duckdb::sel_t>(base_row));
        } else {
          duckdb::FlatVector::SetNull(target, row, true);
        }
        continue;
      }
      switch (field.kind) {
        case FieldKind::Text:
        case FieldKind::Cast:
          SetString(target, row, value->text);
          break;
        case FieldKind::Json:
          SetString(target, row, JsonText(*value));
          break;
        case FieldKind::List:
        case FieldKind::Struct:
          WriteField(_field_nodes[i], *value, field.name, row);
          break;
      }
    }
  }

  void Flush(const duckdb::Vector& base, std::span<duckdb::Vector> targets,
             duckdb::idx_t count) {
    const auto fields = _layout.Fields();
    _staging.SetChildCardinality(count);
    for (size_t i = 0; i < fields.size(); ++i) {
      if (fields[i].kind == FieldKind::Cast) {
        duckdb::VectorOperations::Cast(_context, _staging.data[i], targets[i],
                                       count);
      }
    }
    for (auto& node : _nodes) {
      if (node.stage && node.size != 0) {
        duckdb::Vector cast{node.type, node.size};
        duckdb::VectorOperations::Cast(_context, *node.stage, cast, node.size);
        duckdb::VectorOperations::Copy(cast, *node.target, node.size, 0, 0);
      }
    }
    for (auto& text : _text_fields) {
      text.target->SetValue(text.row, text.value);
    }
    if (_base_fields.empty()) {
      return;
    }
    const auto& base_children = duckdb::StructVector::GetEntries(base);
    for (auto& field : _base_fields) {
      duckdb::SelectionVector sel{&field.base_row, 1};
      duckdb::VectorOperations::Copy(
        base_children[field.field], targets[field.field], sel, 1, 0, field.row);
    }
  }

 private:
  std::string_view JsonText(const JsonValue& value) {
    if (value.kind != JsonKind::String) {
      return value.text;
    }
    _escaped.Clear();
    _escaped.String(value.text);
    return _escaped.View();
  }

  static constexpr size_t kNoNode = std::numeric_limits<size_t>::max();

  size_t PlanNode(const duckdb::LogicalType& type) {
    const auto id = _nodes.size();
    _nodes.push_back({.type = type, .kind = KindOfField(type)});
    std::vector<size_t> children;
    if (type.id() == duckdb::LogicalTypeId::LIST) {
      children.push_back(PlanNode(duckdb::ListType::GetChildType(type)));
    } else if (type.id() == duckdb::LogicalTypeId::STRUCT) {
      irs::containers::ReserveMore(
        children, duckdb::StructType::GetChildTypes(type).size());
      for (const auto& child : duckdb::StructType::GetChildTypes(type)) {
        children.push_back(PlanNode(child.second));
      }
    }
    auto& node = _nodes[id];
    node.children = std::move(children);
    node.found.resize(node.children.size());
    if (node.kind == FieldKind::Json || node.kind == FieldKind::Cast) {
      node.stage_capacity = STANDARD_VECTOR_SIZE;
    }
    return id;
  }

  void BindNode(size_t id, duckdb::Vector& target) {
    auto& node = _nodes[id];
    node.target = &target;
    node.size = 0;
    if (node.stage_capacity != 0) {
      node.stage = std::make_unique<duckdb::Vector>(
        duckdb::LogicalType::VARCHAR, node.stage_capacity);
      duckdb::FlatVector::ValidityMutable(*node.stage)
        .SetAllInvalid(node.stage_capacity);
    }
    if (node.kind == FieldKind::List) {
      duckdb::ListVector::SetListSize(target, 0);
      BindNode(node.children[0], duckdb::ListVector::GetChildMutable(target));
    } else if (node.kind == FieldKind::Struct) {
      auto& entries = duckdb::StructVector::GetEntries(target);
      for (size_t i = 0; i < node.children.size(); ++i) {
        BindNode(node.children[i], entries[i]);
      }
    }
  }

  void WriteField(size_t id, const JsonValue& value, std::string_view name,
                  duckdb::idx_t row) {
    const auto kind = _nodes[id].kind;
    if (value.kind == JsonKind::String) {
      WriteText(id, value.text, row);
      return;
    }
    if (kind == FieldKind::List && value.kind != JsonKind::Array) {
      ThrowExpectedArray(name);
    }
    if (kind == FieldKind::Struct && value.kind != JsonKind::Object) {
      ThrowCompositeMismatch(value.kind);
    }
    ReadJson(_nested, value.text,
             [&](ondemand::document& doc,
                 const duckdb::JSONSource& source) -> simdjson::error_code {
               if (kind == FieldKind::List) {
                 ondemand::array array;
                 if (const auto error = doc.get_array().get(array)) {
                   return error;
                 }
                 return WriteList(id, source, array, name, row);
               }
               ondemand::object object;
               if (const auto error = doc.get_object().get(object)) {
                 return error;
               }
               return WriteStruct(id, source, object, row);
             });
  }

  void WriteNull(size_t id, duckdb::idx_t row) {
    auto& node = _nodes[id];
    if (node.stage) {
      Stage(node, row).SetInvalid(row);
    }
    duckdb::FlatVector::SetNull(*node.target, row, true);
  }

  duckdb::ValidityMask& Stage(NestedNode& node, duckdb::idx_t row) {
    if (row >= node.stage_capacity) {
      const auto capacity = std::max(row + 1, 2 * node.stage_capacity);
      node.stage->Reserve(capacity);
      auto& validity = duckdb::FlatVector::ValidityMutable(*node.stage);
      for (auto i = node.stage_capacity; i < capacity; ++i) {
        validity.SetInvalid(i);
      }
      node.stage_capacity = capacity;
    }
    node.size = std::max(node.size, row + 1);
    return duckdb::FlatVector::ValidityMutable(*node.stage);
  }

  void WriteText(size_t id, std::string_view text, duckdb::idx_t row) {
    auto& node = _nodes[id];
    switch (node.kind) {
      case FieldKind::Text:
        duckdb::FlatVector::ValidityMutable(*node.target).SetValid(row);
        SetString(*node.target, row, text);
        return;
      case FieldKind::Json:
      case FieldKind::Cast:
        Stage(node, row).SetValid(row);
        SetString(*node.stage, row, text);
        return;
      case FieldKind::List:
      case FieldKind::Struct:
        _text_fields.emplace_back(
          node.target, row,
          duckdb::Value{std::string{text}}.CastAs(_context, node.type));
        return;
    }
  }

  simdjson::error_code WriteList(size_t id, const duckdb::JSONSource& source,
                                 ondemand::array array, std::string_view key,
                                 duckdb::idx_t row) {
    auto& target = *_nodes[id].target;
    const auto child = _nodes[id].children[0];
    const auto offset = duckdb::ListVector::GetListSize(target);
    duckdb::idx_t length = 0;
    for (auto element_result : array) {
      ondemand::value element;
      if (const auto error = std::move(element_result).get(element)) {
        return error;
      }
      duckdb::ListVector::Reserve(target, offset + length + 1);
      if (const auto error =
            WriteElement(child, source, element, key, offset + length)) {
        return error;
      }
      ++length;
      duckdb::ListVector::SetListSize(target, offset + length);
    }
    duckdb::FlatVector::ValidityMutable(target).SetValid(row);
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(target)[row] = {
      offset, length};
    return simdjson::SUCCESS;
  }

  simdjson::error_code WriteStruct(size_t id, const duckdb::JSONSource& source,
                                   ondemand::object object, duckdb::idx_t row) {
    const auto& children = duckdb::StructType::GetChildTypes(_nodes[id].type);
    absl::c_fill(_nodes[id].found, 0);
    for (auto field_result : object) {
      ondemand::field field;
      if (const auto error = std::move(field_result).get(field)) {
        return error;
      }
      std::string_view key;
      if (const auto error = field.unescaped_key().get(key)) {
        return error;
      }
      key = CheckText(key);
      const auto it = absl::c_find_if(children, [&](const auto& child) {
        return child.first.GetIdentifierName() == key;
      });
      if (it != children.end()) {
        const auto index = static_cast<size_t>(it - children.begin());
        _nodes[id].found[index] = 1;
        if (const auto error = WriteElement(_nodes[id].children[index], source,
                                            field.value(), key, row)) {
          return error;
        }
      }
    }
    for (size_t i = 0; i < children.size(); ++i) {
      if (!_nodes[id].found[i]) {
        WriteNull(_nodes[id].children[i], row);
      }
    }
    duckdb::FlatVector::ValidityMutable(*_nodes[id].target).SetValid(row);
    return simdjson::SUCCESS;
  }

  simdjson::error_code WriteElement(size_t id, const duckdb::JSONSource& source,
                                    ondemand::value element,
                                    std::string_view key, duckdb::idx_t row) {
    JsonKind value;
    if (const auto error = KindOf(element, value)) {
      return error;
    }
    if (value == JsonKind::Null) {
      WriteNull(id, row);
      return simdjson::SUCCESS;
    }
    const auto kind = _nodes[id].kind;
    if (kind == FieldKind::Json) {
      JsonValue read;
      if (const auto error = ReadValue(source, element, true, read)) {
        return error;
      }
      WriteText(id, JsonText(read), row);
      return simdjson::SUCCESS;
    }
    std::string_view text;
    if (value == JsonKind::String) {
      if (const auto error = element.get_string().get(text)) {
        return error;
      }
      WriteText(id, CheckText(text), row);
      return simdjson::SUCCESS;
    }
    if (kind == FieldKind::List) {
      if (value != JsonKind::Array) {
        ThrowExpectedArray(key);
      }
      ondemand::array array;
      if (const auto error = element.get_array().get(array)) {
        return error;
      }
      return WriteList(id, source, array, key, row);
    }
    if (kind == FieldKind::Struct) {
      if (value != JsonKind::Object) {
        ThrowCompositeMismatch(value);
      }
      ondemand::object object;
      if (const auto error = element.get_object().get(object)) {
        return error;
      }
      return WriteStruct(id, source, object, row);
    }
    if (const auto error = element.raw_json().get(text)) {
      return error;
    }
    WriteText(id, source.Original(absl::StripTrailingAsciiWhitespace(text)),
              row);
    return simdjson::SUCCESS;
  }

  duckdb::ClientContext& _context;
  const RecordLayout& _layout;
  duckdb::DataChunk _staging;
  duckdb::JSONTreeParser _nested;
  duckdb::JSONStringWriter _escaped{
    duckdb::JSONWriteFlags::ALLOW_INVALID_UNICODE};
  std::vector<NestedNode> _nodes;
  std::vector<size_t> _field_nodes;
  std::vector<BaseField> _base_fields;
  std::vector<TextField> _text_fields;
};

struct JsonRecordState final : duckdb::LocalTableFunctionState {
  JsonRecordState(duckdb::ClientContext& context, const RecordLayout& layout)
    : writer{context, layout},
      parser{duckdb::JSON_TYPE_READ_FLAGS,
             duckdb::BufferAllocator::Get(context)},
      width{layout.Fields().size()} {}

  std::span<std::optional<JsonValue>> AddRecord() {
    fields.resize(fields.size() + width);
    ++records;
    return std::span{fields}.last(width);
  }

  std::span<const std::optional<JsonValue>> Record(size_t record) const {
    return std::span{fields}.subspan(record * width, width);
  }

  RecordWriter writer;
  duckdb::JSONTreeParser parser;
  size_t width;
  std::vector<std::optional<JsonValue>> fields;
  duckdb::idx_t base_row = 0;
  size_t records = 0;
  size_t next_record = 0;
  duckdb::idx_t next_row = 0;
};

std::unique_ptr<duckdb::LocalTableFunctionState> InitJsonRecordState(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState*) {
  return std::make_unique<JsonRecordState>(
    context.client,
    irs::utils::downCast<JsonRecordBindData>(*input.bind_data).layout);
}

simdjson::error_code ParseRecords(ondemand::document& doc,
                                  const duckdb::JSONSource& source,
                                  const RecordLayout& layout,
                                  JsonRecordState& state) {
  JsonKind kind;
  if (const auto error = KindOf(doc, kind)) {
    return error;
  }
  if (kind == JsonKind::Object) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("cannot call json_populate_recordset on an object"));
  }
  if (kind != JsonKind::Array) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("cannot call json_populate_recordset on a scalar"));
  }
  ondemand::array array;
  if (const auto error = doc.get_array().get(array)) {
    return error;
  }
  for (auto element_result : array) {
    ondemand::value element;
    if (const auto error = std::move(element_result).get(element)) {
      return error;
    }
    JsonKind element_kind;
    if (const auto error = KindOf(element, element_kind)) {
      return error;
    }
    if (element_kind != JsonKind::Object) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "argument of json_populate_recordset must be an array of objects"));
    }
    ondemand::object object;
    if (const auto error = element.get_object().get(object)) {
      return error;
    }
    if (const auto error = layout.Scan(source, object, state.AddRecord())) {
      return error;
    }
  }
  return simdjson::SUCCESS;
}

duckdb::OperatorResultType JsonPopulateRecordsetFunction(
  duckdb::ExecutionContext&, duckdb::TableFunctionInput& data,
  duckdb::DataChunk& input, duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<JsonRecordState>(*data.local_state);
  const auto& layout =
    irs::utils::downCast<JsonRecordBindData>(*data.bind_data).layout;
  duckdb::UnifiedVectorFormat json;
  input.data[1].ToUnifiedFormat(json);
  const auto* jsons =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(json);
  auto& base = input.data[0];
  base.Flatten();
  state.writer.Reset(output.data);
  duckdb::idx_t count = 0;
  while (count < STANDARD_VECTOR_SIZE) {
    if (state.next_record < state.records) {
      state.writer.Write(state.Record(state.next_record++), base,
                         state.base_row, output.data, count++);
      continue;
    }
    if (state.next_row == input.size()) {
      break;
    }
    const auto row = state.next_row++;
    state.fields.clear();
    state.records = 0;
    state.next_record = 0;
    state.base_row = row;
    const auto index = json.sel->get_index(row);
    if (!json.validity.RowIsValid(index)) {
      continue;
    }
    ReadJson(state.parser, jsons[index].AsView(),
             [&](ondemand::document& doc, const duckdb::JSONSource& source) {
               state.fields.clear();
               state.records = 0;
               return ParseRecords(doc, source, layout, state);
             });
  }
  if (count == 0) {
    output.SetChildCardinality(0);
    state.next_row = 0;
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }
  state.writer.Flush(base, output.data, count);
  output.SetChildCardinality(count);
  return duckdb::OperatorResultType::HAVE_MORE_OUTPUT;
}

const duckdb::LogicalType& RowType(const duckdb::LogicalType& type,
                                   std::string_view function) {
  if (type.id() != duckdb::LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("first argument of ", function, " must be a row type"));
  }
  return type;
}

std::unique_ptr<duckdb::FunctionData> JsonPopulateRecordsetBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput& input,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  const auto& children = duckdb::StructType::GetChildTypes(
    RowType(input.input_table_types[0], "json_populate_recordset"));
  irs::containers::ReserveMore(names, children.size());
  irs::containers::ReserveMore(return_types, children.size());
  for (const auto& [name, type] : children) {
    names.push_back(name);
    return_types.push_back(type);
  }
  return std::make_unique<JsonRecordBindData>(RecordLayout{children});
}

duckdb::TableFunction MakeJsonPopulateRecordsetFunction(
  const std::vector<duckdb::LogicalType>& arguments) {
  duckdb::TableFunction function{duckdb::Identifier{"json_populate_recordset"},
                                 arguments,
                                 nullptr,
                                 JsonPopulateRecordsetBind,
                                 nullptr,
                                 InitJsonRecordState};
  function.in_out_function = JsonPopulateRecordsetFunction;
  function.return_type =
    duckdb::TableFunctionReturnType::TABLE_RETURNING_FUNCTION;
  return function;
}

struct JsonPopulateRecordState final : duckdb::FunctionLocalState {
  JsonPopulateRecordState(duckdb::ClientContext& context,
                          const RecordLayout& layout)
    : writer{context, layout},
      parser{duckdb::JSON_TYPE_READ_FLAGS,
             duckdb::BufferAllocator::Get(context)},
      record(layout.Fields().size()) {}

  RecordWriter writer;
  duckdb::JSONTreeParser parser;
  std::vector<std::optional<JsonValue>> record;
};

std::unique_ptr<duckdb::FunctionData> JsonPopulateRecordBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto& type =
    RowType(input.GetArguments()[0]->GetReturnType(), "json_populate_record");
  input.GetBoundFunction().SetReturnType(type);
  return std::make_unique<JsonRecordBindData>(
    RecordLayout{duckdb::StructType::GetChildTypes(type)});
}

std::unique_ptr<duckdb::FunctionLocalState> InitJsonPopulateRecordState(
  duckdb::ExpressionState& state, const duckdb::BoundFunctionExpression&,
  duckdb::FunctionData* bind_data) {
  return std::make_unique<JsonPopulateRecordState>(
    state.GetContext(),
    irs::utils::downCast<JsonRecordBindData>(*bind_data).layout);
}

void JsonPopulateRecordFunction(duckdb::DataChunk& args,
                                duckdb::ExpressionState& state,
                                duckdb::Vector& result) {
  auto& local = irs::utils::downCast<JsonPopulateRecordState>(
    *duckdb::ExecuteFunctionState::GetFunctionState(state));
  const auto& layout =
    irs::utils::downCast<JsonRecordBindData>(
      *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
         .BindInfo())
      .layout;
  const auto count = args.size();
  auto& base = args.data[0];
  base.Flatten();
  duckdb::UnifiedVectorFormat json;
  args.data[1].ToUnifiedFormat(json);
  const auto* jsons =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(json);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& targets = duckdb::StructVector::GetEntries(result);
  local.writer.Reset(targets);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    absl::c_fill(local.record, std::nullopt);
    const auto index = json.sel->get_index(row);
    const bool has_json = json.validity.RowIsValid(index);
    if (has_json) {
      ReadJson(local.parser, jsons[index].AsView(),
               [&](ondemand::document& doc,
                   const duckdb::JSONSource& source) -> simdjson::error_code {
                 absl::c_fill(local.record, std::nullopt);
                 JsonKind kind;
                 if (const auto error = KindOf(doc, kind)) {
                   return error;
                 }
                 if (kind != JsonKind::Object) {
                   ThrowCompositeMismatch(kind);
                 }
                 ondemand::object object;
                 if (const auto error = doc.get_object().get(object)) {
                   return error;
                 }
                 return layout.Scan(source, object, local.record);
               });
    }
    local.writer.Write(local.record, base, row, targets, row);
    if (!has_json && duckdb::FlatVector::IsNull(base, row)) {
      duckdb::FlatVector::SetNull(result, row, true);
    }
  }
  local.writer.Flush(base, targets, count);
}

template<typename Members>
void WriteJsonObject(duckdb::Vector& result, duckdb::JSONStringWriter& out,
                     duckdb::VectorWriter<duckdb::string_t>& writer,
                     duckdb::idx_t count, Members members) {
  duckdb::string_t object;
  duckdb::JSONWriteToVector(result, 0, out, object, [&] {
    out.Raw("{");
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto [key, value] = members(i);
      if (!key.IsValid()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("null value not allowed for object key"));
      }
      if (i != 0) {
        out.Raw(", ");
      }
      out.String(key.GetValue().AsView());
      out.Raw(" : ");
      if (value.IsValid()) {
        out.String(value.GetValue().AsView());
      } else {
        out.Raw(duckdb::JSONStringWriter::NULL_TEXT);
      }
    }
    out.Raw("}");
    return true;
  });
  writer.WriteValue(object);
}

void JsonObjectFromPairsFunction(duckdb::DataChunk& args,
                                 duckdb::ExpressionState&,
                                 duckdb::Vector& result) {
  const auto lists =
    args.data[0].Values<duckdb::VectorListType<duckdb::string_t>>();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  duckdb::JSONStringWriter out{duckdb::JSONWriteFlags::ALLOW_INVALID_UNICODE};
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto list = lists[row];
    if (!list.IsValid()) {
      writer.WriteNull();
      continue;
    }
    if (list.GetListLength() % 2 != 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                      ERR_MSG("array must have even number of elements"));
    }
    WriteJsonObject(result, out, writer, list.GetListLength() / 2, [&](auto i) {
      return std::pair{list.GetChildValue(2 * i),
                       list.GetChildValue(2 * i + 1)};
    });
  }
}

void JsonObjectFromRowsFunction(duckdb::DataChunk& args,
                                duckdb::ExpressionState&,
                                duckdb::Vector& result) {
  const auto lists =
    args.data[0]
      .Values<
        duckdb::VectorListType<duckdb::VectorListType<duckdb::string_t>>>();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  duckdb::JSONStringWriter out{duckdb::JSONWriteFlags::ALLOW_INVALID_UNICODE};
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto list = lists[row];
    if (!list.IsValid()) {
      writer.WriteNull();
      continue;
    }
    for (const auto pair : list.GetChildValues()) {
      if (!pair.IsValid() || pair.GetListLength() != 2) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                        ERR_MSG("array must have two columns"));
      }
    }
    WriteJsonObject(result, out, writer, list.GetListLength(), [&](auto i) {
      const auto pair = list.GetChildValue(i);
      return std::pair{pair.GetChildValue(0), pair.GetChildValue(1)};
    });
  }
}

std::unique_ptr<duckdb::FunctionData> JsonObjectFromTextBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto text = input.TryGetConstant(0);
  bool rows = false;
  if (text) {
    const auto value = text->DefaultCastAs(duckdb::LogicalType::VARCHAR);
    const auto literal =
      absl::StripLeadingAsciiWhitespace(duckdb::StringValue::Get(value));
    rows =
      literal.starts_with('{') &&
      absl::StripLeadingAsciiWhitespace(literal.substr(1)).starts_with('{');
  }
  const auto texts = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  auto& function = input.GetBoundFunction();
  function.GetArguments()[0] = rows ? duckdb::LogicalType::LIST(texts) : texts;
  function.SetFunctionCallback(rows ? JsonObjectFromRowsFunction
                                    : JsonObjectFromPairsFunction);
  return nullptr;
}

void JsonObjectFromKeysFunction(duckdb::DataChunk& args,
                                duckdb::ExpressionState&,
                                duckdb::Vector& result) {
  const auto keys =
    args.data[0].Values<duckdb::VectorListType<duckdb::string_t>>();
  const auto values =
    args.data[1].Values<duckdb::VectorListType<duckdb::string_t>>();
  auto writer =
    duckdb::FlatVector::Writer<duckdb::string_t>(result, args.size());
  duckdb::JSONStringWriter out{duckdb::JSONWriteFlags::ALLOW_INVALID_UNICODE};
  for (duckdb::idx_t row = 0; row < args.size(); ++row) {
    const auto key_list = keys[row];
    const auto value_list = values[row];
    if (!key_list.IsValid() || !value_list.IsValid()) {
      writer.WriteNull();
      continue;
    }
    if (key_list.GetListLength() != value_list.GetListLength()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                      ERR_MSG("mismatched array dimensions"));
    }
    WriteJsonObject(result, out, writer, key_list.GetListLength(), [&](auto i) {
      return std::pair{key_list.GetChildValue(i), value_list.GetChildValue(i)};
    });
  }
}

}  // namespace

bool ConstantPathSteps(const duckdb::Expression& expr,
                       std::span<const duckdb::JSONPathStep>& steps) {
  if (expr.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  const auto& call =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(expr);
  if (const auto* constant = ConstantPath(call)) {
    steps = constant->path.Steps();
    return true;
  }
  const auto& function = call.Function();
  const std::string_view name = function.GetName();
  if (function.GetBindCallback() != duckdb::JSONReadFunctionData::Bind ||
      (name != "json_extract" && name != "json_extract_string" &&
       name != "->>")) {
    return false;
  }
  const auto& read =
    irs::utils::downCast<duckdb::JSONReadFunctionData>(*call.BindInfo());
  steps = read.parsed.steps;
  return read.constant;
}

void RegisterPgJsonFunctions(duckdb::BuiltinFunctions& loader) {
  auto JSON = duckdb::LogicalType::JSON();
  auto VARCHAR = duckdb::LogicalType::VARCHAR;
  auto BIGINT = duckdb::LogicalType::BIGINT;
  const auto texts = duckdb::LogicalType::LIST(VARCHAR);
  constexpr auto kJson = JSONPathOutput::JSON_RAW;
  constexpr auto kText = JSONPathOutput::TEXT_RAW;

  loader.AddFunction(MakeExtractFunction<kJson, PathArgs::Index>(
    "json_extract_index", {JSON, BIGINT}, false));
  loader.AddFunction(MakeExtractFunction<kJson, PathArgs::Key>(
    "json_extract_field", {JSON, VARCHAR}, false));
  loader.AddFunction(MakeExtractFunction<kText, PathArgs::Index>(
    "json_extract_index_text", {JSON, BIGINT}, false));
  loader.AddFunction(MakeExtractFunction<kText, PathArgs::Key>(
    "json_extract_field_text", {JSON, VARCHAR}, false));

  for (auto function : {MakeExtractFunction<kJson, PathArgs::Variadic>(
                          "json_extract_path", {JSON}),
                        MakeExtractFunction<kText, PathArgs::Variadic>(
                          "json_extract_path_text", {JSON})}) {
    function.GetSignature()
      .AddArgs("args", VARCHAR)
      .AddKwargs("kwargs", VARCHAR);
    loader.AddFunction(std::move(function));
  }

  loader.AddFunction(MakeExtractFunction<kJson, PathArgs::List>(
    "pg_json_extract_path", {JSON, texts}));
  loader.AddFunction(MakeExtractFunction<kText, PathArgs::List>(
    "pg_json_extract_path_text", {JSON, texts}));

  loader.AddFunction(
    duckdb::ScalarFunction{"jsonin", {VARCHAR}, JSON, JsonInFunction});

  loader.AddFunction(duckdb::ScalarFunction{"json_typeof",
                                            {JSON},
                                            VARCHAR,
                                            JsonTypeofFunction,
                                            nullptr,
                                            nullptr,
                                            JsonFunctionState::Init});

  for (const auto* name : {"json_extract", "->>", "json_extract_string"}) {
    duckdb::ScalarFunctionSet set{name};
    if (std::string_view{name} == "json_extract") {
      set.AddFunction(
        MakeExtractFunction<kJson, PathArgs::Index>(name, {JSON, BIGINT}));
      set.AddFunction(
        MakeExtractFunction<kJson, PathArgs::Key>(name, {JSON, VARCHAR}));
    } else {
      set.AddFunction(
        MakeExtractFunction<kText, PathArgs::Index>(name, {JSON, BIGINT}));
      set.AddFunction(
        MakeExtractFunction<kText, PathArgs::Key>(name, {JSON, VARCHAR}));
    }
    loader.AddFunction(set);
  }

  using enum duckdb::TableFunctionReturnType;
  loader.AddFunction(MakeJsonSetFunction<JsonSetFunction::ArrayElements>(
    "json_array_elements", SET_RETURNING_FUNCTION));
  loader.AddFunction(MakeJsonSetFunction<JsonSetFunction::ArrayElementsText>(
    "json_array_elements_text", SET_RETURNING_FUNCTION));
  loader.AddFunction(MakeJsonSetFunction<JsonSetFunction::EachText>(
    "json_each_text", TABLE_RETURNING_FUNCTION));
  loader.AddFunction(MakeJsonSetFunction<JsonSetFunction::ObjectKeys>(
    "json_object_keys", SET_RETURNING_FUNCTION));

  {
    duckdb::TableFunctionSet set{"json_populate_recordset"};
    for (const auto& arguments :
         {std::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY, JSON},
          std::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY, JSON,
                                           duckdb::LogicalType::BOOLEAN}}) {
      set.AddFunction(MakeJsonPopulateRecordsetFunction(arguments));
    }
    loader.AddFunction(std::move(set));
  }
  {
    duckdb::ScalarFunctionSet set{"json_populate_record"};
    for (const auto& arguments :
         {std::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY, JSON},
          std::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY, JSON,
                                           duckdb::LogicalType::BOOLEAN}}) {
      duckdb::ScalarFunction function{
        "json_populate_record",     arguments,
        duckdb::LogicalType::ANY,   JsonPopulateRecordFunction,
        JsonPopulateRecordBind,     nullptr,
        InitJsonPopulateRecordState};
      function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      function.SetStability(duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY);
      function.GetSignature().SetRecordResult();
      set.AddFunction(std::move(function));
    }
    set.SetFallible();
    loader.AddFunction(std::move(set));
  }

  loader.AddAlias("json_build_array", "json_array");
  loader.AddAlias("json_build_object", "json_object");
  loader.AddAlias("to_jsonb", "to_json");

  for (auto function : {
         duckdb::ScalarFunction{
           "json_object", {texts}, JSON, JsonObjectFromPairsFunction},
         duckdb::ScalarFunction{"json_object",
                                {duckdb::LogicalType::LIST(texts)},
                                JSON,
                                JsonObjectFromRowsFunction},
         duckdb::ScalarFunction{
           "json_object", {texts, texts}, JSON, JsonObjectFromKeysFunction},
         duckdb::ScalarFunction{"json_object",
                                {VARCHAR},
                                JSON,
                                JsonObjectFromPairsFunction,
                                JsonObjectFromTextBind},
       }) {
    function.SetFallible();
    loader.AddFunction(std::move(function));
  }
}

}  // namespace sdb::connector
