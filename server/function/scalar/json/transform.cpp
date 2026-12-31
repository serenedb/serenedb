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

#include "server/function/scalar/json/transform.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <optional>
#include <ranges>
#include <span>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/json/direct.hpp"
#include "server/formats/json/scan.hpp"
#include "server/function/scalar/date/civil_read.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {

JSONTransformOptions::JSONTransformOptions(const JSONTransformOptions& other)
  : strict_cast(other.strict_cast),
    error_duplicate_key(other.error_duplicate_key),
    error_missing_key(other.error_missing_key),
    error_unknown_key(other.error_unknown_key),
    delay_error(other.delay_error),
    rendering(other.rendering),
    date_format_map(other.date_format_map),
    error_message(other.error_message),
    object_index(other.object_index),
    parameters(other.parameters) {
  parameters.error_message = &error_message;
}

JSONTransformOptions& JSONTransformOptions::operator=(
  const JSONTransformOptions& other) {
  strict_cast = other.strict_cast;
  error_duplicate_key = other.error_duplicate_key;
  error_missing_key = other.error_missing_key;
  error_unknown_key = other.error_unknown_key;
  delay_error = other.delay_error;
  rendering = other.rendering;
  date_format_map = other.date_format_map;
  error_message = other.error_message;
  object_index = other.object_index;
  parameters = other.parameters;
  parameters.error_message = &error_message;
  return *this;
}

//! Forward declaration for recursion
static LogicalType StructureStringToType(const JSONNode& val,
                                         BindScalarFunctionInput& input);

static LogicalType StructureStringToTypeArray(const JSONNode& arr,
                                              BindScalarFunctionInput& input) {
  if (arr.size != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Too many values in array of JSON structure"));
  }
  return LogicalType::LIST(StructureStringToType(*arr.First(), input));
}

static LogicalType StructureToTypeObject(const JSONNode& obj,
                                         BindScalarFunctionInput& input) {
  irs::containers::FlatHashSet<std::string_view> names;
  names.reserve(obj.size);
  child_list_t<LogicalType> child_types;
  child_types.reserve(obj.size);
  for (auto& key : obj.Keys()) {
    auto& val = *(&key + 1);
    const auto key_str = key.GetString();
    if (key_str.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Empty key in object in JSON structure"));
    }
    if (!names.insert(key_str).second) {
      JSONCommon::ThrowValFormatError(
        "Duplicate keys in object in JSON structure: ", val);
    }
    child_types.emplace_back(key_str, StructureStringToType(val, input));
  }
  D_ASSERT(obj.size == names.size());
  if (child_types.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Empty object in JSON structure"));
  }
  return LogicalType::STRUCT(std::move(child_types));
}

static LogicalType StructureStringToType(const JSONNode& val,
                                         BindScalarFunctionInput& input) {
  StackDepth::Check();
  switch (val.type) {
    case JSONValueType::ARRAY:
      return StructureStringToTypeArray(val, input);
    case JSONValueType::OBJECT:
      return StructureToTypeObject(val, input);
    case JSONValueType::STRING:
      return input.GetNamedType(val.GetString());
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("invalid JSON structure"));
  }
}

static std::unique_ptr<FunctionData> JSONTransformBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  auto structure_val = input.GetConstant(1);
  if (structure_val.IsNull() ||
      arguments[1]->GetReturnType() == LogicalTypeId::SQLNULL) {
    bound_function.SetReturnType(LogicalTypeId::SQLNULL);
  } else {
    auto json_structure_val =
      structure_val.DefaultTryCastAs(LogicalType::JSON());
    if (!json_structure_val) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Cannot cast JSON structure to string"));
    }
    auto structure_string = json_structure_val->GetValueUnsafe<string_t>();
    JSONTreeParser parser(JSONCommon::READ_FLAG);
    auto& root = JSONCommon::ReadDocument(parser, structure_string);
    bound_function.SetReturnType(StructureStringToType(root, input));
    bound_function.SetParallelUnsafe(BoundCastExpression::IsParallelUnsafe(
      input.GetClientContext(),
      input.HasBinder() ? &input.GetBinder() : nullptr,
      bound_function.GetReturnType()));
  }
  return std::make_unique<VariableReturnBindData>(
    bound_function.GetReturnType());
}

static std::unique_ptr<FunctionData> JSONTransformDeserialize(
  Deserializer& deserializer, BoundScalarFunction& bound_function) {
  auto data = VariableReturnBindData::Deserialize(deserializer, bound_function);
  bound_function.SetParallelUnsafe(BoundCastExpression::IsParallelUnsafe(
    deserializer.Get<ClientContext&>(), nullptr,
    downCast<VariableReturnBindData>(*data).stype));
  return data;
}

bool JSONTransform::CastValues(Vector& source, Vector& result,
                               const idx_t count, JSONTransformOptions& options,
                               bool success) {
  auto context = options.parameters.context;
  bool cast;
  if (context && options.rendering != ValueRendering::NATIVE &&
      source.GetType().id() == LogicalTypeId::VARCHAR) {
    irs::pg::SqlErrorData error;
    cast = MakeValueDecoder(*context, result.GetType(), options.rendering)
             ->Decode(source, result, 0, count, error);
    if (!cast) {
      options.error_message = std::move(error.errmsg);
    }
  } else if (context) {
    cast = VectorOperations::TryCast(*context, source, result, count,
                                     &options.error_message);
  } else {
    cast = VectorOperations::DefaultTryCast(source, result, count,
                                            &options.error_message);
  }
  if (!cast && options.strict_cast) {
    options.object_index = 0;  // Can't get line number information here
    options.error_message +=
      "\n If this error occurred during read_json, line/object number "
      "information is approximate";
    success = false;
  }
  return success;
}

// The formats in the order that decides how a text is read: a year of two
// digits comes before one of four, as %Y reads 97 too, and among the formats
// that differ only in the order of day, month and year those that read every
// sampled text come first.
static absl::InlinedVector<const JSONDateFormat*, 16> InOrder(
  const std::vector<JSONDateFormat>& candidates, uint32_t fitting_formats) {
  absl::InlinedVector<const JSONDateFormat*, 16> formats;
  formats.reserve(candidates.size());
  for (const auto& candidate : std::views::reverse(candidates)) {
    formats.push_back(&candidate);
  }
  const auto fits = [&](const JSONDateFormat& format) {
    return (format.shown_by & fitting_formats) != 0;
  };
  absl::c_stable_sort(formats, [&](const auto* a, const auto* b) {
    return a->group == b->group ? fits(*a) > fits(*b) : a->group > b->group;
  });
  return formats;
}

template<typename T>
static bool FormatStrings(const Vector& string_vector, Vector& result,
                          const idx_t count, const uint32_t fitting_formats,
                          JSONTransformOptions& options) {
  const auto formats =
    InOrder(options.date_format_map->GetFormats(result.GetType().id()),
            fitting_formats);
  const auto strings = FlatVector::GetData<string_t>(string_vector);
  const auto& validity = FlatVector::Validity(string_vector);
  T value;
  const auto find_for = [&](const string_t& text) {
    return absl::c_find_if(formats, [&](const auto* format) {
      return format->format.TryParse(text.AsView(), value);
    });
  };

  // The texts that look like the first one are read a vector at a time
  auto typical = absl::c_find_if(formats, [&](const auto* format) {
    return (format->bit & fitting_formats) != 0;
  });
  for (idx_t row = 0; row < count; row++) {
    if (validity.RowIsValid(row)) {
      if (const auto found = find_for(strings[row]); found != formats.end()) {
        typical = found;
        break;
      }
    }
  }
  if (typical == formats.end()) {
    typical = formats.begin();
  }
  const auto other_group = [&](const auto* format) {
    return format->group != (*typical)->group;
  };
  const auto begin = std::find_if_not(formats.begin(), typical, other_group);
  const std::span<const JSONDateFormat* const> alike{
    begin, std::find_if(typical, formats.end(), other_group)};

  const auto& first = alike.front()->format;
  bool success = true;
  irs::civil::ReadVector<T>(
    string_vector, count, result, first.Plans(),
    [&](const string_t& text, idx_t row) -> std::optional<T> {
      if (absl::c_any_of(alike.subspan(1),
                         [&](const auto* format) {
                           return format->format.Plans().Read(text.AsView(),
                                                              value);
                         }) ||
          find_for(text) != formats.end()) {
        return value;
      }
      if (success && options.strict_cast) {
        options.object_index = row;
        first.TryParse(text.AsView(), value, &options.error_message);
        success = false;
      }
      return std::nullopt;
    });
  return success;
}

bool JSONTransform::UsesDateFormats(
  const LogicalType& type, optional_ptr<const DateFormatMap> date_format_map) {
  return (type == LogicalTypeId::TIMESTAMP || type == LogicalTypeId::DATE) &&
         date_format_map && date_format_map->HasFormats(type.id());
}

static bool FastDates(const Vector& string_vector, Vector& result,
                      const idx_t count) {
  const auto strings = FlatVector::GetData<string_t>(string_vector);
  const auto& string_validity = FlatVector::Validity(string_vector);
  auto dates = FlatVector::GetDataMutable<date_t>(result);
  auto& validity = FlatVector::ValidityMutable(result);
  for (idx_t i = 0; i < count; i++) {
    if (!string_validity.RowIsValid(i)) {
      validity.SetInvalid(i);
      continue;
    }
    if (!FastDate(strings[i].GetData(), strings[i].GetSize(), dates[i])) {
      return false;
    }
  }
  return true;
}

static bool ParseTimestamps(Vector& string_vector, Vector& result,
                            const idx_t count, JSONTransformOptions& options) {
  static const StrpTimeFormat NO_FORMAT;
  const auto& type = result.GetType();
  TimestampTzReader zoned(*options.parameters.context);
  const ValueParseContext context{
    .date_format = &NO_FORMAT,
    .timestamp_format =
      &options.date_format_map->GetFormats(type.id()).front().format,
    .limit = nullptr,
    .separator = '.',
    .zoned = &zoned,
  };
  idx_t failed = count;
  WithValueParser<TextForm::DuckDB>(
    type, context, [&](auto parsed, auto parse) {
      using T = typename decltype(parsed)::type;
      const auto strings = FlatVector::GetData<string_t>(string_vector);
      const auto& string_validity = FlatVector::Validity(string_vector);
      auto values = FlatVector::GetDataMutable<T>(result);
      auto& validity = FlatVector::ValidityMutable(result);
      for (idx_t i = count; i-- > 0;) {
        if (!string_validity.RowIsValid(i)) {
          validity.SetInvalid(i);
        } else if (!parse(strings[i].GetData(), strings[i].GetSize(),
                          values[i])) {
          validity.SetInvalid(i);
          failed = i;
        }
      }
      return true;
    });
  if (failed == count) {
    return true;
  }
  Vector string(string_vector, failed, failed + 1);
  Vector value(type, 1);
  return JSONTransform::CastValues(string, value, 1, options, true);
}

bool JSONTransform::TransformStrings(Vector& string_vector, Vector& result,
                                     const idx_t count,
                                     const uint32_t fitting_formats,
                                     JSONTransformOptions& options) {
  if (UsesDateFormats(result.GetType(), options.date_format_map)) {
    return result.GetType() == LogicalTypeId::DATE
             ? FormatStrings<date_t>(string_vector, result, count,
                                     fitting_formats, options)
             : FormatStrings<timestamp_t>(string_vector, result, count,
                                          fitting_formats, options);
  }
  if (result.GetType() == LogicalType::DATE &&
      FastDates(string_vector, result, count)) {
    return true;
  }
  if (options.date_format_map && options.parameters.context &&
      options.rendering == ValueRendering::NATIVE &&
      options.date_format_map->HasFormats(result.GetType().id())) {
    return ParseTimestamps(string_vector, result, count, options);
  }
  return CastValues(string_vector, result, count, options, true);
}

bool JSONTransform::ParsesFromString(const LogicalType& type) {
  if (type.IsJSONType()) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::ENUM:
    case LogicalTypeId::DATE:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::UUID:
    case LogicalTypeId::BIT:
      return true;
    default:
      return false;
  }
}

bool JSONTransform::ReadsRawNumbers(const LogicalType& type) {
  return TypeVisitor::Contains(type, LogicalTypeId::DECIMAL) ||
         TypeVisitor::Contains(type, LogicalTypeId::BIGNUM);
}

namespace {

static_assert(JSONTreeParser::PADDING >= simdjson::SIMDJSON_PADDING);

struct JSONTransformLocalState : public JSONFunctionLocalState {
  explicit JSONTransformLocalState(Allocator& allocator)
    : JSONFunctionLocalState(allocator), memory(allocator) {
    document_parser.set_allocator(&memory.callbacks);
  }
  explicit JSONTransformLocalState(ClientContext& context)
    : JSONFunctionLocalState(context), memory(BufferAllocator::Get(context)) {
    document_parser.set_allocator(&memory.callbacks);
  }

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    return std::make_unique<JSONTransformLocalState>(state.GetContext());
  }
  static std::unique_ptr<FunctionLocalState> InitCast(
    CastLocalStateParameters& parameters) {
    return parameters.context
             ? std::make_unique<JSONTransformLocalState>(*parameters.context)
             : std::make_unique<JSONTransformLocalState>(
                 Allocator::DefaultAllocator());
  }

  std::vector<JsonDirectNode> nodes;
  idx_t root = DConstants::INVALID_INDEX;
  JSONParserBuffers memory;
  simdjson::ondemand::parser document_parser;
  std::vector<char> documents;
  std::vector<AllocatedData> rewrites;
  JSONTransformOptions options{false, false, false, false};
  std::unique_ptr<JsonDirectDecoder> decoder;
};

const char* InPlace(const string_t& input) {
  const auto data = input.GetData();
  const auto size = input.GetSize();
  return JsonContainerStart(data, size) < size ? JSONPaddingReadable(data, size)
                                               : nullptr;
}

void ValidateRowsFrom(JSONTreeParser& parser,
                      const UnifiedVectorFormat& input_data,
                      const string_t* inputs, idx_t first, idx_t count) {
  for (idx_t j = first; j < count; j++) {
    const auto idx = input_data.sel->get_index(j);
    if (!input_data.validity.RowIsValid(idx)) {
      continue;
    }
    JSONParseError error;
    const auto data = inputs[idx].GetData();
    const auto size = inputs[idx].GetSize();
    if (!parser.Validate(data, size, size, error)) {
      JSONCommon::ThrowParseError(data, size, error);
    }
  }
}

bool TransformDecoded(const UnifiedVectorFormat& input_data,
                      const string_t* inputs, const idx_t count, Vector& result,
                      JSONTransformLocalState& lstate,
                      JsonDirectDecoder& decoder,
                      JSONTransformOptions& options) {
  constexpr idx_t padding = JSONTreeParser::PADDING;
  auto& parser = lstate.parser;
  lstate.rewrites.clear();
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto idx = input_data.sel->get_index(i);
    if (input_data.validity.RowIsValid(idx) && !InPlace(inputs[idx])) {
      total += inputs[idx].GetSize() + 2 + padding;
    }
  }
  if (lstate.documents.size() < total) {
    lstate.documents.resize(total);
  }
  Vector direct(result.GetType(), count);
  decoder.Bind(lstate.root, direct, count);
  const idx_t root = lstate.root;
  char* document_data = lstate.documents.data();
  for (idx_t i = 0; i < count; i++) {
    const auto idx = input_data.sel->get_index(i);
    if (!input_data.validity.RowIsValid(idx)) {
      decoder.Null(root, i);
      continue;
    }
    const auto input = inputs[idx].GetData();
    const auto size = inputs[idx].GetSize();
    decoder.current_row = i;
    auto status = JsonDecodeStatus::SYNTAX;
    if (!StringUtil::ByteOrderMarkSize({input, size})) {
      if (const char* readable = InPlace(inputs[idx])) {
        status =
          decoder.DecodeContainer(root, lstate.document_parser, &lstate.memory,
                                  readable, size, size + padding, i);
      } else if (JsonContainerStart(input, size) < size) {
        memcpy(document_data, input, size);
        status =
          decoder.DecodeContainer(root, lstate.document_parser, &lstate.memory,
                                  document_data, size, size + 2 + padding, i);
        document_data += size + 2 + padding;
      } else {
        const idx_t wrapped = WrapJSONScalar(document_data, input, size);
        status =
          decoder.DecodeWrapped(root, lstate.document_parser, &lstate.memory,
                                document_data, wrapped, wrapped + padding, i);
        document_data += size + 2 + padding;
      }
    }
    if (status == JsonDecodeStatus::SYNTAX) {
      JSONParseError error;
      AllocatedData rewrite;
      idx_t wrapped;
      if (!JSONRewritePadded(parser, lstate.writer, input, size, true, rewrite,
                             wrapped, error)) {
        JSONCommon::ThrowParseError(input, size, error);
      }
      decoder.Null(root, i);
      status = decoder.DecodeWrapped(
        root, lstate.document_parser, &lstate.memory,
        char_ptr_cast(rewrite.get()), wrapped, wrapped + padding, i);
      lstate.rewrites.push_back(std::move(rewrite));
      if (status == JsonDecodeStatus::SYNTAX) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("JSON that parses does not decode: ",
                                std::string_view(input, size)));
      }
    }
    if (status == JsonDecodeStatus::CONVERSION) {
      ValidateRowsFrom(parser, input_data, inputs, i, count);
      options.object_index = i;
      return false;
    }
  }
  bool success = decoder.Finish(root, count);
  if (decoder.Failed()) {
    const idx_t first = decoder.FirstErrorRow();
    ValidateRowsFrom(parser, input_data, inputs, first, count);
    options.error_message = decoder.FirstError();
    options.object_index = first;
    success = false;
  }
  result.Reference(direct);
  return success;
}

bool TransformDirect(const UnifiedVectorFormat& input_data,
                     const string_t* inputs, const idx_t count, Vector& result,
                     JSONTransformLocalState& lstate,
                     JSONTransformOptions& options) {
  if (lstate.root == DConstants::INVALID_INDEX) {
    JsonPlanOptions plan;
    plan.rendering =
      options.rendering != ValueRendering::NATIVE && options.parameters.context;
    plan.postgres_blobs = true;
    plan.date_format_map = options.date_format_map;
    lstate.root = PlanJsonNode(lstate.nodes, result.GetType(), nullptr, plan);
    for (auto& node : lstate.nodes) {
      if ((node.kind == JsonDirectKind::VALUE ||
           node.kind == JsonDirectKind::MAP) &&
          node.fast == JsonDirectFast::STRING) {
        node.fast = JsonDirectFast::NONE;
      }
    }
    lstate.decoder = std::make_unique<JsonDirectDecoder>(
      lstate.nodes, lstate.options, lstate.parser, lstate.writer);
  }
  lstate.options = options;
  lstate.decoder->Reset(options.delay_error);
  const bool success = TransformDecoded(
    input_data, inputs, count, result, lstate, *lstate.decoder, lstate.options);
  options.error_message = lstate.options.error_message;
  options.object_index = lstate.options.object_index;
  return success;
}

}  // namespace

static bool TransformFunctionInternal(const Vector& input, const idx_t count,
                                      Vector& result,
                                      JSONTransformLocalState& lstate,
                                      JSONTransformOptions& options) {
  UnifiedVectorFormat input_data;
  input.ToUnifiedFormat(input_data);
  auto inputs = UnifiedVectorFormat::GetData<string_t>(input_data);

  auto& parser = lstate.parser;
  parser.SetFlags(JSONTransform::ReadsRawNumbers(result.GetType())
                    ? JSONCommon::READ_FLAG | JSONReadFlags::NUMBER_AS_RAW
                    : JSONCommon::READ_FLAG);
  parser.Clear();
  return TransformDirect(input_data, inputs, count, result, lstate, options);
}

template<bool strict>
static void TransformFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  auto& lstate = downCast<JSONTransformLocalState>(
    JSONFunctionLocalState::ResetAndGet(state));

  JSONTransformOptions options(strict, strict, strict, false);
  options.parameters.context = &state.GetContext();
  if (!TransformFunctionInternal(args.data[0], args.size(), result, lstate,
                                 options)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG(options.error_message));
  }
}

static void GetTransformFunctionInternal(ScalarFunctionSet& set,
                                         const LogicalType& input_type) {
  ScalarFunction fun({}, LogicalType::ANY, TransformFunction<false>,
                     JSONTransformBind, nullptr, JSONTransformLocalState::Init);
  fun.SetSerializeCallback(VariableReturnBindData::Serialize);
  fun.SetDeserializeCallback(JSONTransformDeserialize);
  fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("structure", LogicalType::VARCHAR);
  set.AddFunction(fun);
}

ScalarFunctionSet JSONFunctions::GetTransformFunction() {
  ScalarFunctionSet set("json_transform");
  GetTransformFunctionInternal(set, LogicalType::VARCHAR);
  GetTransformFunctionInternal(set, LogicalType::JSON());
  set.SetFallible();
  return set;
}

static void GetTransformStrictFunctionInternal(ScalarFunctionSet& set,
                                               const LogicalType& input_type) {
  ScalarFunction fun({}, LogicalType::ANY, TransformFunction<true>,
                     JSONTransformBind, nullptr, JSONTransformLocalState::Init);
  fun.SetSerializeCallback(VariableReturnBindData::Serialize);
  fun.SetDeserializeCallback(JSONTransformDeserialize);
  fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("structure", LogicalType::VARCHAR);
  set.AddFunction(fun);
}

ScalarFunctionSet JSONFunctions::GetTransformStrictFunction() {
  ScalarFunctionSet set("json_transform_strict");
  GetTransformStrictFunctionInternal(set, LogicalType::VARCHAR);
  GetTransformStrictFunctionInternal(set, LogicalType::JSON());
  set.SetFallible();
  return set;
}

static bool JSONToAnyCast(Vector& source, Vector& result, idx_t count,
                          CastParameters& parameters) {
  auto& lstate = downCast<JSONTransformLocalState>(*parameters.local_state);
  lstate.arena.Reset();

  JSONTransformOptions options(true, true, true, true);
  options.delay_error = true;
  options.parameters.context = parameters.context;

  auto success =
    TransformFunctionInternal(source, count, result, lstate, options);
  if (!success) {
    HandleCastError::AssignError(options.error_message, parameters,
                                 ERRCODE_INVALID_TEXT_REPRESENTATION);
  }
  return success;
}

static BoundCastInfo JSONToAnyCastBind(BindCastInput& input,
                                       const LogicalType& source,
                                       const LogicalType& target) {
  return BoundCastInfo(JSONToAnyCast, nullptr,
                       JSONTransformLocalState::InitCast);
}

void JSONFunctions::RegisterJSONTransformCastFunctions(
  BuiltinFunctions& loader) {
  // JSON can be cast to anything
  for (const auto& type : LogicalType::AllTypes()) {
    if (type.id() == LogicalTypeId::VARCHAR) {
      // We skip this one here as it's handled in json_functions.cpp
      continue;
    }
    const auto target_type = [&] -> LogicalType {
      switch (type.id()) {
        case LogicalTypeId::STRUCT:
          return LogicalType::STRUCT({{"any", LogicalType::ANY}});
        case LogicalTypeId::TUPLE:
          return LogicalType::TUPLE({LogicalType::ANY});
        case LogicalTypeId::LIST:
          return LogicalType::LIST(LogicalType::ANY);
        case LogicalTypeId::MAP:
          return LogicalType::MAP(LogicalType::ANY, LogicalType::ANY);
        case LogicalTypeId::UNION:
          return LogicalType::UNION({{"any", LogicalType::ANY}});
        case LogicalTypeId::ARRAY:
          return LogicalType::ARRAY(LogicalType::ANY, optional_idx());
        default:
          return type;
      }
    }();
    // Going from JSON to another type has the same cost as going from VARCHAR
    // to that type
    const auto json_to_target_cost = CastFunctionSet::Get().ImplicitCastCost(
      LogicalType::VARCHAR, target_type);
    loader.AddCastFunction(LogicalType::JSON(), target_type, JSONToAnyCastBind,
                           json_to_target_cost);
  }
}

}  // namespace duckdb
