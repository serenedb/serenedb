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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <ranges>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/string_copy.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geojson_writer.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/union.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

static constexpr const char* JSON_COPY_TO_JSON_INTERNAL_NAME =
  "__internal_json_copy_to_json";

struct JSONCreateFunctionData : public FunctionData {
 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<JSONCreateFunctionData>();
  }
  bool Equals(const FunctionData& other_p) const override { return true; }
};

enum class JSONGeometryFormat : uint8_t {
  WKT,
  GEOJSON,
};

struct JSONCopyFormatOptions {
  JSONGeometryFormat geometry_format = JSONGeometryFormat::GEOJSON;
  optional_ptr<StrfTimeFormat> date_format;
  optional_ptr<StrfTimeFormat> timestamp_format;
  optional_ptr<ClientContext> context;
  optional_ptr<const Expression> timestamptz_format_expression;
  optional_ptr<const Expression> timestamptz_ns_format_expression;
};

static JSONGeometryFormat ParseGeometryFormat(std::string_view value) {
  const auto format = magic_enum::enum_cast<JSONGeometryFormat>(
    value, magic_enum::case_insensitive);
  if (!format) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Invalid value \"", value,
              "\" for json_geometry_format, expected 'wkt' or 'geojson'"));
  }
  return *format;
}

void JsonGeometryFormatSetting::OnSet(SettingCallbackInfo&, Value& parameter) {
  ParseGeometryFormat(StringValue::Get(parameter));
}

static JSONGeometryFormat ClientGeometryFormat(ClientContext& context) {
  return ParseGeometryFormat(Settings::Get<JsonGeometryFormatSetting>(context));
}

static JSONCopyFormatOptions ClientFormatOptions(ClientContext& context) {
  JSONCopyFormatOptions result;
  result.context = context;
  result.geometry_format = ClientGeometryFormat(context);
  return result;
}

struct JSONCopyToJSONFunctionData : public TableFunctionData {
 public:
  JSONCopyToJSONFunctionData(
    bool has_date_format_p, std::string date_format_string_p,
    StrfTimeFormat date_format_p, bool has_timestamp_format_p,
    std::string timestamp_format_string_p, StrfTimeFormat timestamp_format_p,
    std::unique_ptr<Expression> timestamptz_format_expression_p,
    std::unique_ptr<Expression> timestamptz_ns_format_expression_p)
    : has_date_format(has_date_format_p),
      has_timestamp_format(has_timestamp_format_p),
      date_format_string(std::move(date_format_string_p)),
      date_format(std::move(date_format_p)),
      timestamp_format_string(std::move(timestamp_format_string_p)),
      timestamp_format(std::move(timestamp_format_p)),
      timestamptz_format_expression(std::move(timestamptz_format_expression_p)),
      timestamptz_ns_format_expression(
        std::move(timestamptz_ns_format_expression_p)) {}

  JSONCopyFormatOptions GetFormatOptions(ClientContext& context) const {
    auto result = ClientFormatOptions(context);
    result.date_format = has_date_format
                           ? optional_ptr<StrfTimeFormat>(
                               const_cast<StrfTimeFormat*>(&date_format))
                           : nullptr;
    result.timestamp_format =
      has_timestamp_format ? optional_ptr<StrfTimeFormat>(
                               const_cast<StrfTimeFormat*>(&timestamp_format))
                           : nullptr;
    result.timestamptz_format_expression =
      timestamptz_format_expression
        ? optional_ptr<const Expression>(timestamptz_format_expression.get())
        : nullptr;
    result.timestamptz_ns_format_expression =
      timestamptz_ns_format_expression
        ? optional_ptr<const Expression>(timestamptz_ns_format_expression.get())
        : nullptr;
    return result;
  }

 public:
  bool has_date_format;
  bool has_timestamp_format;
  std::string date_format_string;
  StrfTimeFormat date_format;
  std::string timestamp_format_string;
  StrfTimeFormat timestamp_format;
  std::unique_ptr<Expression> timestamptz_format_expression;
  std::unique_ptr<Expression> timestamptz_ns_format_expression;
};

struct FeatureColumns {
  bool operator==(const FeatureColumns&) const = default;

  static FeatureColumns Of(const LogicalType& row, optional_idx geometry,
                           optional_idx id) {
    FeatureColumns columns{.geometry = geometry, .id = id};
    for (idx_t at = 0; at != StructType::GetChildCount(row); ++at) {
      if (geometry != at && id != at) {
        columns.properties.push_back(at);
      }
    }
    return columns;
  }

  optional_idx geometry;
  optional_idx id;
  std::vector<idx_t> properties;
};

struct JSONCopyToGeoJSONFunctionData : public TableFunctionData {
 public:
  JSONCopyToGeoJSONFunctionData(
    std::unique_ptr<JSONCopyToJSONFunctionData> formats_p,
    FeatureColumns columns_p, bool write_bbox_p)
    : formats(std::move(formats_p)),
      columns(std::move(columns_p)),
      write_bbox(write_bbox_p) {}

 public:
  std::unique_ptr<JSONCopyToJSONFunctionData> formats;
  FeatureColumns columns;
  bool write_bbox;
};

static bool HasOwnJSONCast(const CastFunctionSet& casts,
                           const LogicalType& type) {
  return type.Base().IsNamed() &&
         casts.HasExactRegisteredCast(type, LogicalType::JSON());
}

enum class JSONFor : uint8_t {
  SQL,
  FILE,
};

static bool IsWrittenAsText(const LogicalType& type, JSONFor use) {
  if (type.id() == LogicalTypeId::BLOB) {
    return use == JSONFor::SQL;
  }
  const auto& base = type.Base();
  return base.IsIntegral() && base.IsNamed() &&
         sdb::catalog::IsBuiltin(base.Oid()) &&
         !irs::pg::IsCardinalNumber(base);
}

static LogicalType GetJSONType(const CastFunctionSet& casts,
                               const LogicalType& type, JSONFor use) {
  if (type.IsJSONType()) {
    return type;
  }
  if (HasOwnJSONCast(casts, type)) {
    return LogicalType::JSON();
  }
  if (IsWrittenAsText(type, use)) {
    return LogicalType::VARCHAR;
  }

  switch (type.id()) {
    // These types can go directly into JSON
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::BIT:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::ENUM:
    case LogicalTypeId::DATE:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::UUID:
    case LogicalTypeId::BIGNUM:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      return type;
    case LogicalTypeId::VARIANT:
      return LogicalType::JSON();
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::STRUCT:
    // A TUPLE is an unnamed struct: it is serialized as a JSON array (matching
    // how Python serializes tuples)
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::UNION:
      return TypeVisitor::ReplaceChildren(type, [&](const LogicalType& child) {
        return GetJSONType(casts, child, use);
      });
    case LogicalTypeId::MAP: {
      return LogicalType::MAP(
        MapType::KeyType(type),
        GetJSONType(casts, MapType::ValueType(type), use));
    }
    // All other types (e.g. date) are cast to VARCHAR
    default:
      return LogicalTypeId::VARCHAR;
  }
}

static std::unique_ptr<FunctionData> JSONCreateBindParams(
  BindScalarFunctionInput& input, bool object) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto& casts = CastFunctionSet::Get();
  auto& bound_arguments = bound_function.GetArguments();
  bound_arguments.clear();
  bound_arguments.reserve(arguments.size());
  for (idx_t i = 0; i < arguments.size(); i++) {
    auto& type = arguments[i]->GetReturnType();
    if (arguments[i]->HasParameter()) {
      throw irs::ParameterNotResolved{};
    } else if (object && i % 2 == 0) {
      if (type != LogicalType::VARCHAR) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("json_object() keys must be VARCHAR, add an explicit cast to "
                  "argument ",
                  SQLQuotedIdentifier::ToString(arguments[i]->GetName())));
      }
      bound_arguments.emplace_back(LogicalType::VARCHAR);
    } else {
      // Value, cast to types that we can put in JSON
      bound_arguments.push_back(GetJSONType(casts, type, JSONFor::SQL));
    }
  }
  return std::make_unique<JSONCreateFunctionData>();
}

static std::unique_ptr<FunctionData> JSONObjectBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() % 2 != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("json_object() requires an even number of arguments"));
  }
  return JSONCreateBindParams(input, true);
}

static std::unique_ptr<FunctionData> JSONArrayBind(
  BindScalarFunctionInput& input) {
  return JSONCreateBindParams(input, false);
}

static std::unique_ptr<FunctionData> ToJSONBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("to_json() takes exactly one argument"));
  }
  return JSONCreateBindParams(input, false);
}

static std::unique_ptr<FunctionData> ArrayToJSONBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("array_to_json() takes exactly one argument"));
  }
  auto arg_id = arguments[0]->GetReturnType().id();
  if (arguments[0]->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (arg_id != LogicalTypeId::LIST && arg_id != LogicalTypeId::ARRAY &&
      arg_id != LogicalTypeId::SQLNULL) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("array_to_json() argument type must be LIST or ARRAY"));
  }
  return JSONCreateBindParams(input, false);
}

static void NameFields(BindScalarFunctionInput& input) {
  auto& row = input.GetArguments()[0];
  if (row->GetReturnType().id() != LogicalTypeId::TUPLE) {
    return;
  }
  child_list_t<LogicalType> fields;
  for (const auto& [_, type] :
       StructType::GetChildTypes(row->GetReturnType())) {
    fields.emplace_back(Identifier(absl::StrCat("f", fields.size() + 1)), type);
  }
  row =
    BoundCastExpression::AddCastToType(input.GetClientContext(), std::move(row),
                                       LogicalType::STRUCT(std::move(fields)));
}

static std::unique_ptr<FunctionData> RowToJSONBind(
  BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  if (arguments.size() != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("row_to_json() takes exactly one argument"));
  }
  auto arg_id = arguments[0]->GetReturnType().id();
  if (arguments[0]->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (arg_id == LogicalTypeId::TUPLE) {
    NameFields(input);
  } else if (arg_id != LogicalTypeId::STRUCT &&
             arg_id != LogicalTypeId::SQLNULL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("row_to_json() argument type must be STRUCT"));
  }
  return JSONCreateBindParams(input, false);
}

static bool BindJSONCopyFormat(ClientContext& context, Expression& argument,
                               const std::string& name,
                               std::string& format_string,
                               StrfTimeFormat& format) {
  if (argument.HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (!argument.IsFoldable()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG("json_copy_to_json ", name, " format must be a constant"),
      CURSOR_POS(argument));
  }
  auto value = ExpressionExecutor::EvaluateScalar(context, argument);
  if (value.IsNull()) {
    return false;
  }
  if (value.type().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("json_copy_to_json ", name, " format must be VARCHAR or NULL"));
  }
  format_string = StringValue::Get(value);
  auto error = StrTimeFormat::ParseFormatSpecifier(format_string, format);
  if (!error.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
      ERR_MSG("Failed to parse format specifier ", format_string, ": ", error),
      CURSOR_POS(argument));
  }
  return true;
}

static void ParseJSONCopyFormatString(const std::string& format_string,
                                      const std::string& name,
                                      StrfTimeFormat& format) {
  auto error = StrTimeFormat::ParseFormatSpecifier(format_string, format);
  if (!error.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                    ERR_MSG("Failed to parse ", name, " format specifier ",
                            format_string, ": ", error));
  }
}

static std::unique_ptr<Expression> BindJSONCopyTimestampTZFormatter(
  ClientContext& context, const std::string& format_string,
  const LogicalType& type) {
  std::unique_ptr<Expression> expr =
    std::make_unique<BoundReferenceExpression>(type, 0);
  return BindCopyTimeFormat(context, expr, std::string_view(), format_string);
}

static std::unique_ptr<JSONCopyToJSONFunctionData>
CreateJSONCopyToJSONFunctionData(ClientContext& context, bool has_date_format,
                                 std::string date_format_string,
                                 bool has_timestamp_format,
                                 std::string timestamp_format_string) {
  StrfTimeFormat date_format;
  StrfTimeFormat timestamp_format;
  if (has_date_format) {
    ParseJSONCopyFormatString(date_format_string, "date", date_format);
  }
  if (has_timestamp_format) {
    ParseJSONCopyFormatString(timestamp_format_string, "timestamp",
                              timestamp_format);
  }

  std::unique_ptr<Expression> timestamptz_format_expression;
  std::unique_ptr<Expression> timestamptz_ns_format_expression;
  if (has_timestamp_format) {
    timestamptz_format_expression = BindJSONCopyTimestampTZFormatter(
      context, timestamp_format_string, LogicalType::TIMESTAMP_TZ);
    timestamptz_ns_format_expression = BindJSONCopyTimestampTZFormatter(
      context, timestamp_format_string, LogicalType::TIMESTAMP_TZ_NS);
  }

  return std::make_unique<JSONCopyToJSONFunctionData>(
    has_date_format, std::move(date_format_string), std::move(date_format),
    has_timestamp_format, std::move(timestamp_format_string),
    std::move(timestamp_format), std::move(timestamptz_format_expression),
    std::move(timestamptz_ns_format_expression));
}

static std::unique_ptr<JSONCopyToJSONFunctionData>
CreateJSONCopyToJSONFunctionData(ClientContext& context,
                                 Expression& date_argument,
                                 Expression& timestamp_argument) {
  StrfTimeFormat date_format;
  StrfTimeFormat timestamp_format;
  std::string date_format_string;
  std::string timestamp_format_string;
  auto has_date_format = BindJSONCopyFormat(context, date_argument, "date",
                                            date_format_string, date_format);
  auto has_timestamp_format =
    BindJSONCopyFormat(context, timestamp_argument, "timestamp",
                       timestamp_format_string, timestamp_format);
  return CreateJSONCopyToJSONFunctionData(
    context, has_date_format, std::move(date_format_string),
    has_timestamp_format, std::move(timestamp_format_string));
}

static std::unique_ptr<JSONCopyToJSONFunctionData> CreateJSONCopyFormats(
  ClientContext& context, const std::string& date_format,
  const std::string& timestamp_format) {
  const auto constant = [](const std::string& format) {
    return std::make_unique<BoundConstantExpression>(
      format.empty() ? Value(LogicalType::VARCHAR) : Value(format));
  };
  return CreateJSONCopyToJSONFunctionData(context, *constant(date_format),
                                          *constant(timestamp_format));
}

static std::unique_ptr<FunctionData> JSONCopyToJSONBind(
  BindScalarFunctionInput&) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG(JSON_COPY_TO_JSON_INTERNAL_NAME, " is for internal use only"));
}

static constexpr auto JSON_CREATE_FLAGS = JSONCommon::WRITE_FLAG;
static constexpr char JSON_COMMA[] = ",";

static inline char* CopyText(char* out, const char* text, idx_t size) {
  CopyBytesWithSlack(out, text, size);
  return out + size;
}

template<idx_t N>
static inline char* AppendText(char* out, const char (&text)[N]) {
  memcpy(out, text, N - 1);
  return out + N - 1;
}

static inline char* WriteNull(char* out) {
  memcpy(out, JSONStringWriter::NULL_TEXT.data(),
         JSONStringWriter::NULL_TEXT.size());
  return out + JSONStringWriter::NULL_TEXT.size();
}

struct JSONTexts {
  const char* data = nullptr;
  const idx_t* offsets = nullptr;

  const char* Begin(idx_t row) const { return data + offsets[row]; }
  idx_t Length(idx_t row) const { return offsets[row + 1] - offsets[row]; }
  idx_t Bytes(idx_t begin, idx_t end) const {
    return offsets[end] - offsets[begin];
  }
};

class JSONTextsWriter {
 public:
  JSONTextsWriter(ArenaAllocator& offset_arena, ArenaAllocator& arena,
                  idx_t count, idx_t size)
    : offsets(reinterpret_cast<idx_t*>(
        offset_arena.AllocateAligned(sizeof(idx_t) * (count + 1)))) {
    const auto capacity = size + STRING_COPY_SLACK;
    buffer.Into(char_ptr_cast(arena.Allocate(capacity)), capacity, &arena);
    offsets[0] = 0;
  }

  char* At() { return buffer.Target() + buffer.Size(); }
  char* Reserve(idx_t size) { return buffer.Reserve(size + STRING_COPY_SLACK); }
  void MoveTo(const char* at) { buffer.RawEnd(at); }
  void EndRow(idx_t row, const char* end) {
    buffer.RawEnd(end);
    offsets[row + 1] = buffer.Size();
  }
  JSONTexts Texts() const { return {buffer.Target(), offsets}; }

 private:
  JSONStringWriter buffer;
  idx_t* offsets;
};

struct JSONEncodeContext {
  JSONEncodeContext(JSONFunctionLocalState& lstate,
                    const JSONCopyFormatOptions& options_p)
    : arena(lstate.arena),
      parser(lstate.parser),
      writer(lstate.writer),
      options(options_p),
      zone(options_p.context ? lstate.Zone(*options_p.context.get_mutable())
                             : nullptr) {}

  ArenaAllocator& arena;
  JSONTreeParser& parser;
  JSONStringWriter& writer;
  const JSONCopyFormatOptions& options;
  const TimestampTzZone* zone;
};

struct JSONMember {
  std::string_view key;
  JSONTexts texts;
  optional_ptr<Vector> scalar;
  optional_ptr<Vector> scalar_list;
  optional_ptr<Vector> nested;
  optional_ptr<Vector> nested_list;
  std::vector<JSONMember> members;
};

static void EncodeStructMembers(JSONEncodeContext& ctx, Vector& value_v,
                                idx_t count, std::vector<JSONMember>& members);

static JSONTexts EncodeValues(JSONEncodeContext& ctx, Vector& value_v,
                              idx_t count, ArenaAllocator& text_arena);

static JSONTexts EncodeNulls(JSONEncodeContext& ctx, idx_t count,
                             ArenaAllocator& text_arena) {
  JSONTextsWriter texts(ctx.arena, text_arena, count, count * 4);
  for (idx_t i = 0; i < count; i++) {
    texts.EndRow(i, WriteNull(texts.At()));
  }
  return texts.Texts();
}

struct JSONStringEscape {
  static idx_t Size(std::string_view value, const void*) {
    return JSONStringWriter::CheckedStringLength(value, JSON_CREATE_FLAGS);
  }
  static constexpr idx_t PLAIN_EXTRA = 2;
  static char* Write(char* out, std::string_view value, const void*) {
    return JSONStringWriter::WriteEscapedString(out, value);
  }
  static char* WritePlain(char* out, std::string_view value) {
    *out++ = '"';
    memcpy(out, value.data(), value.size());
    out += value.size();
    *out++ = '"';
    return out;
  }
};

struct JSONValueText {
  ValueTextColumn value;
  TextStringCell strings;
};

static TextColumn BindJSONText(JSONValueText& text, const LogicalType& type,
                               const UnifiedVectorFormat& data,
                               const ValueTextFraming& framing,
                               ArenaAllocator& arena) {
  if (type.id() != LogicalTypeId::VARCHAR) {
    return text.value.Bind<TextForm::Json>(type, data, framing);
  }
  text.strings.data = &data;
  text.strings.null_text = framing.null_text;
  text.strings.arena = &arena;
  return BindTextStrings<JSONStringEscape>(text.strings);
}

static JSONTexts EncodeValueTexts(JSONEncodeContext& ctx, Vector& value_v,
                                  idx_t count, ArenaAllocator& text_arena) {
  UnifiedVectorFormat value_data;
  value_v.ToUnifiedFormat(value_data);
  JSONValueText value_text;
  ValueTextFraming framing;
  framing.null_text = JSONStringWriter::NULL_TEXT;
  framing.zone = ctx.zone;
  const auto column =
    BindJSONText(value_text, value_v.GetType(), value_data, framing, ctx.arena);
  auto sizes = reinterpret_cast<uint32_t*>(
    ctx.arena.AllocateAligned(sizeof(uint32_t) * std::max<idx_t>(count, 1)));
  column.size(column, 0, count, sizes);
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    total += sizes[i];
  }
  JSONTextsWriter texts(ctx.arena, text_arena, count, total);
  auto cursors = reinterpret_cast<char**>(
    ctx.arena.AllocateAligned(sizeof(char*) * std::max<idx_t>(count, 1)));
  char* out = texts.Reserve(total);
  for (idx_t i = 0; i < count; i++) {
    cursors[i] = out;
    out += sizes[i];
  }
  column.write(column, 0, count, cursors);
  for (idx_t i = 0; i < count; i++) {
    texts.EndRow(i, cursors[i]);
  }
  return texts.Texts();
}

template<typename WRITE>
static JSONTexts EncodeStringValues(JSONEncodeContext& ctx,
                                    const Vector& value_v, idx_t count,
                                    ArenaAllocator& text_arena, WRITE&& write) {
  UnifiedVectorFormat value_data;
  value_v.ToUnifiedFormat(value_data);
  const auto values = UnifiedVectorFormat::GetData<string_t>(value_data);
  JSONTextsWriter texts(ctx.arena, text_arena, count, count * 16);
  for (idx_t i = 0; i < count; i++) {
    const auto idx = value_data.sel->get_index(i);
    if (!value_data.validity.RowIsValid(idx)) {
      texts.EndRow(i, WriteNull(texts.Reserve(4)));
      continue;
    }
    texts.EndRow(i, write(texts, values[idx]));
  }
  return texts.Texts();
}

static char* WriteVerbatim(JSONTextsWriter& texts, std::string_view text) {
  const auto out = texts.Reserve(text.size());
  memcpy(out, text.data(), text.size());
  return out + text.size();
}

static JSONTexts EncodeRawStrings(JSONEncodeContext& ctx, const Vector& value_v,
                                  idx_t count, ArenaAllocator& text_arena) {
  return EncodeStringValues(
    ctx, value_v, count, text_arena,
    [](JSONTextsWriter& texts, const string_t& value) {
      return WriteVerbatim(texts,
                           std::string_view(value.GetData(), value.GetSize()));
    });
}

static JSONTexts EncodeJSONStrings(JSONEncodeContext& ctx,
                                   const Vector& value_v, idx_t count,
                                   ArenaAllocator& text_arena) {
  return EncodeStringValues(
    ctx, value_v, count, text_arena,
    [&](JSONTextsWriter& texts, const string_t& value) {
      const auto capacity = JSONStringWriter::RewriteReserve(value.GetSize());
      char* out = texts.Reserve(capacity);
      JSONParseError error;
      bool in_place;
      if (!JSONWriteInto(ctx.writer, out, capacity, in_place, [&] {
            return ctx.parser.Write(value.GetData(), value.GetSize(),
                                    ctx.writer, error);
          })) {
        JSONCommon::ThrowParseError(value.GetData(), value.GetSize(), error);
      }
      return in_place ? out + ctx.writer.Size()
                      : WriteVerbatim(texts, ctx.writer.View());
    });
}

static JSONTexts EncodeGeoJSON(JSONEncodeContext& ctx, const Vector& value_v,
                               idx_t count, ArenaAllocator& text_arena,
                               int decimals = NumberText::ALL_DECIMALS) {
  std::string members;
  if (const auto srid = GeoType::GetSrid(value_v.GetType());
      srid != 0 && srid != CoordinateReferenceSystem::kWgs84) {
    irs::geo::AppendCrs(srid, CoordinateReferenceSystem::NameForm::Short,
                        members);
    members.push_back(',');
  }
  const irs::geo::GeometryRows rows{value_v};
  JSONTextsWriter texts(ctx.arena, text_arena, count, count * 64);
  for (idx_t i = 0; i < count; i++) {
    if (rows.IsValid(i)) {
      irs::geo::GeoJsonSink sink{texts, decimals, members};
      rows.Read(i, sink);
    } else {
      texts.MoveTo(WriteNull(texts.Reserve(4)));
    }
    texts.EndRow(i, texts.At());
  }
  return texts.Texts();
}

static JSONTexts EncodeCastStrings(JSONEncodeContext& ctx, Vector& value_v,
                                   idx_t count, ArenaAllocator& text_arena) {
  Vector string_vector(LogicalTypeId::VARCHAR, count);
  VectorOperations::DefaultCast(value_v, string_vector, count);
  return EncodeValueTexts(ctx, string_vector, count, text_arena);
}

template<typename FILL>
static JSONTexts EncodeFormatted(JSONEncodeContext& ctx, idx_t count,
                                 ArenaAllocator& text_arena,
                                 FILL&& fill_strings) {
  Vector string_vector(LogicalType::VARCHAR, count);
  fill_strings(string_vector);
  return EncodeValueTexts(ctx, string_vector, count, text_arena);
}

static JSONTexts EncodeDates(JSONEncodeContext& ctx, Vector& value_v,
                             idx_t count, ArenaAllocator& text_arena) {
  const auto& options = ctx.options;
  if (!options.date_format) {
    return EncodeValueTexts(ctx, value_v, count, text_arena);
  }
  return EncodeFormatted(ctx, count, text_arena, [&](Vector& string_vector) {
    options.date_format.get_mutable()->ConvertDateVector(value_v,
                                                         string_vector);
  });
}

static JSONTexts EncodeTimestamps(JSONEncodeContext& ctx, Vector& value_v,
                                  idx_t count, ArenaAllocator& text_arena) {
  const auto& options = ctx.options;
  if (options.timestamp_format &&
      value_v.GetType().id() != LogicalTypeId::TIMESTAMP) {
    Vector timestamp_vector(LogicalType::TIMESTAMP, count);
    VectorOperations::DefaultCast(value_v, timestamp_vector, count);
    return EncodeTimestamps(ctx, timestamp_vector, count, text_arena);
  }
  if (!options.timestamp_format) {
    return EncodeValueTexts(ctx, value_v, count, text_arena);
  }
  return EncodeFormatted(ctx, count, text_arena, [&](Vector& string_vector) {
    options.timestamp_format.get_mutable()->ConvertTimestampVector(
      value_v, string_vector);
  });
}

static JSONTexts EncodeTimestampsNS(JSONEncodeContext& ctx, Vector& value_v,
                                    idx_t count, ArenaAllocator& text_arena) {
  const auto& options = ctx.options;
  if (!options.timestamp_format) {
    return EncodeValueTexts(ctx, value_v, count, text_arena);
  }
  return EncodeFormatted(ctx, count, text_arena, [&](Vector& string_vector) {
    options.timestamp_format.get_mutable()->ConvertTimestampNSVector(
      value_v, string_vector);
  });
}

static JSONTexts EncodeTimestampsTZ(JSONEncodeContext& ctx, Vector& value_v,
                                    idx_t count, ArenaAllocator& text_arena) {
  const auto& options = ctx.options;
  if (!options.timestamp_format) {
    return EncodeValueTexts(ctx, value_v, count, text_arena);
  }
  return EncodeFormatted(ctx, count, text_arena, [&](Vector& string_vector) {
    auto format_expression =
      value_v.GetType().id() == LogicalTypeId::TIMESTAMP_TZ_NS
        ? options.timestamptz_ns_format_expression
        : options.timestamptz_format_expression;
    if (!options.context || !format_expression) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Missing bound TIMESTAMPTZ formatter for JSON COPY"));
    }
    DataChunk input;
    input.InitializeEmpty({value_v.GetType()});
    input.data[0].Reference(value_v);
    input.CheckCardinality(count);
    ExpressionExecutor executor(*options.context.get_mutable(),
                                *format_expression);
    executor.ExecuteExpression(input, string_vector);
  });
}

static bool EncodesAsValueText(const JSONEncodeContext& ctx,
                               const LogicalType& type) {
  if (type.IsTimestamp()) {
    return !ctx.options.timestamp_format;
  }
  switch (type.id()) {
    case LogicalTypeId::DATE:
      return !ctx.options.date_format;
    case LogicalTypeId::VARCHAR:
      return !type.IsJSONType();
    default:
      return ValueTextColumn::HasText(type.id());
  }
}

static void EncodeMember(JSONEncodeContext& ctx, Vector& value_v, idx_t count,
                         JSONMember& member) {
  if (EncodesAsValueText(ctx, value_v.GetType())) {
    member.scalar = &value_v;
    return;
  }
  if (value_v.GetType().id() == LogicalTypeId::LIST &&
      EncodesAsValueText(ctx, ListType::GetChildType(value_v.GetType()))) {
    member.scalar_list = &value_v;
    return;
  }
  if (value_v.GetType().id() == LogicalTypeId::STRUCT) {
    member.nested = &value_v;
    EncodeStructMembers(ctx, value_v, count, member.members);
    return;
  }
  if (value_v.GetType().id() == LogicalTypeId::LIST &&
      ListType::GetChildType(value_v.GetType()).id() == LogicalTypeId::STRUCT) {
    member.nested_list = &value_v;
    EncodeStructMembers(ctx, ListVector::GetChildMutable(value_v),
                        ListVector::GetListSize(value_v), member.members);
    return;
  }
  member.texts = EncodeValues(ctx, value_v, count, ctx.arena);
}

static std::string_view EncodeKey(JSONEncodeContext& ctx, std::string_view name,
                                  bool first) {
  const auto key = char_ptr_cast(ctx.arena.Allocate(
    JSONStringWriter::MaxStringLength(name.size()) + 2 + STRING_COPY_SLACK));
  auto out = key;
  if (!first) {
    *out++ = ',';
  }
  out = JSONStringWriter::WriteCheckedKey(out, name, JSON_CREATE_FLAGS);
  return std::string_view(key, static_cast<idx_t>(out - key));
}

static void SizeMemberTexts(const TextColumn& column, idx_t begin, idx_t count,
                            uint32_t* sizes) {
  const auto& texts = *static_cast<const JSONTexts*>(column.state);
  for (idx_t i = 0; i < count; i++) {
    sizes[i] = NumericCast<uint32_t>(texts.Length(begin + i));
  }
}

static void WriteMemberTexts(const TextColumn& column, idx_t begin, idx_t count,
                             char** cursors) {
  const auto& texts = *static_cast<const JSONTexts*>(column.state);
  for (idx_t i = 0; i < count; i++) {
    const auto length = texts.Length(begin + i);
    memcpy(cursors[i], texts.Begin(begin + i), length);
    cursors[i] += length;
  }
}

struct JSONMemberColumns {
  JSONMemberColumns(const JSONEncodeContext& ctx,
                    std::span<const JSONMember> members, idx_t count)
    : data(members.size()),
      values(members.size()),
      child_data(members.size()),
      lists(members.size()),
      nested(members.size()),
      structs(members.size()),
      columns(members.size()) {
    ValueTextFraming framing;
    framing.null_text = JSONStringWriter::NULL_TEXT;
    framing.zone = ctx.zone;
    for (idx_t m = 0; m < members.size(); m++) {
      const auto& member = members[m];
      if (member.scalar) {
        member.scalar->ToUnifiedFormat(data[m]);
        columns[m] = BindJSONText(values[m], member.scalar->GetType(), data[m],
                                  framing, ctx.arena);
      } else if (member.scalar_list) {
        auto& list = *member.scalar_list.get_mutable();
        list.ToUnifiedFormat(data[m]);
        auto& child = ListVector::GetChildMutable(list);
        child.ToUnifiedFormat(child_data[m]);
        const auto child_column = BindJSONText(
          values[m], child.GetType(), child_data[m], framing, ctx.arena);
        columns[m] = lists[m].Bind(
          data[m], child_column, {"[", "]", ",", JSONStringWriter::NULL_TEXT});
      } else if (member.nested) {
        member.nested->ToUnifiedFormat(data[m]);
        nested[m] =
          std::make_unique<JSONMemberColumns>(ctx, member.members, count);
        columns[m] = structs[m].Bind(nested[m]->columns, StructShape(data[m]));
      } else if (member.nested_list) {
        auto& list = *member.nested_list.get_mutable();
        list.ToUnifiedFormat(data[m]);
        auto& child = ListVector::GetChildMutable(list);
        const auto child_count = ListVector::GetListSize(list);
        child.ToUnifiedFormat(child_data[m]);
        nested[m] =
          std::make_unique<JSONMemberColumns>(ctx, member.members, child_count);
        const auto child_column =
          structs[m].Bind(nested[m]->columns, StructShape(child_data[m]));
        columns[m] = lists[m].Bind(
          data[m], child_column, {"[", "]", ",", JSONStringWriter::NULL_TEXT});
      } else {
        columns[m].size = SizeMemberTexts;
        columns[m].write = WriteMemberTexts;
        columns[m].state = &member.texts;
      }
      columns[m].prefix = member.key;
    }
  }

  static TextRowShape StructShape(const UnifiedVectorFormat& validity) {
    TextRowShape shape;
    shape.before = "{";
    shape.after = "}";
    shape.row_validity = &validity;
    shape.null_row = JSONStringWriter::NULL_TEXT;
    return shape;
  }

  std::vector<UnifiedVectorFormat> data;
  std::vector<JSONValueText> values;
  std::vector<UnifiedVectorFormat> child_data;
  std::vector<TextListColumn> lists;
  std::vector<std::unique_ptr<JSONMemberColumns>> nested;
  std::vector<TextNestedColumn> structs;
  std::vector<TextColumn> columns;
};

static JSONTexts AssembleMembers(JSONEncodeContext& ctx,
                                 std::span<const JSONMember> members,
                                 idx_t count, char open, char close,
                                 optional_ptr<const UnifiedVectorFormat> parent,
                                 ArenaAllocator& text_arena) {
  JSONMemberColumns member_columns(ctx, members, count);
  auto& columns = member_columns.columns;
  TextRowShape shape;
  shape.before = std::string_view(open == '{' ? "{" : "[", 1);
  shape.after = std::string_view(close == '}' ? "}" : "]", 1);
  if (parent) {
    shape.row_validity = parent.get();
    shape.null_row = JSONStringWriter::NULL_TEXT;
  }
  TextRows rows;
  rows.Measure(columns, 0, count, shape);
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    total += rows.RowSize(i);
  }
  JSONTextsWriter texts(ctx.arena, text_arena, count, total);
  char* base = texts.Reserve(total);
  rows.Write(columns, shape, 0, count, base);
  for (idx_t i = 0; i < count; i++) {
    base += rows.RowSize(i);
    texts.EndRow(i, base);
  }
  return texts.Texts();
}

static void EncodeStructMembers(JSONEncodeContext& ctx, Vector& value_v,
                                idx_t count, std::vector<JSONMember>& members) {
  auto& entries = StructVector::GetEntries(value_v);
  members.resize(entries.size());
  for (idx_t m = 0; m < entries.size(); m++) {
    EncodeMember(ctx, entries[m], count, members[m]);
    members[m].key = EncodeKey(
      ctx, StructType::GetChildName(value_v.GetType(), m).GetIdentifierName(),
      m == 0);
  }
}

static JSONTexts EncodeStructs(JSONEncodeContext& ctx, Vector& value_v,
                               idx_t count, ArenaAllocator& text_arena) {
  std::vector<JSONMember> members;
  EncodeStructMembers(ctx, value_v, count, members);
  UnifiedVectorFormat struct_data;
  value_v.ToUnifiedFormat(struct_data);
  return AssembleMembers(ctx, members, count, '{', '}', struct_data,
                         text_arena);
}

static JSONTexts EncodeTuples(JSONEncodeContext& ctx, Vector& value_v,
                              idx_t count, ArenaAllocator& text_arena) {
  auto& entries = StructVector::GetEntries(value_v);
  std::vector<JSONMember> members(entries.size());
  for (idx_t m = 0; m < entries.size(); m++) {
    EncodeMember(ctx, entries[m], count, members[m]);
    members[m].key = std::string_view(JSON_COMMA, m == 0 ? 0 : 1);
  }
  UnifiedVectorFormat tuple_data;
  value_v.ToUnifiedFormat(tuple_data);
  return AssembleMembers(ctx, members, count, '[', ']', tuple_data, text_arena);
}

template<typename ENTRY>
static JSONTexts AssembleLists(JSONEncodeContext& ctx,
                               const JSONTexts& children,
                               const UnifiedVectorFormat& list_data,
                               idx_t count, ArenaAllocator& text_arena,
                               ENTRY&& get_entry) {
  JSONTextsWriter texts(ctx.arena, text_arena, count, count * 4);
  for (idx_t i = 0; i < count; i++) {
    const auto idx = list_data.sel->get_index(i);
    if (!list_data.validity.RowIsValid(idx)) {
      texts.EndRow(i, WriteNull(texts.Reserve(4)));
      continue;
    }
    const list_entry_t entry = get_entry(idx);
    const auto end = entry.offset + entry.length;
    auto out =
      texts.Reserve(2 + entry.length + children.Bytes(entry.offset, end));
    *out++ = '[';
    for (idx_t k = entry.offset; k < end; k++) {
      out = CopyText(out, children.Begin(k), children.Length(k));
      *out++ = ',';
    }
    out -= entry.length > 0;
    *out++ = ']';
    texts.EndRow(i, out);
  }
  return texts.Texts();
}

static JSONTexts EncodeLists(JSONEncodeContext& ctx, Vector& value_v,
                             idx_t count, ArenaAllocator& text_arena) {
  auto& child_v = ListVector::GetChildMutable(value_v);
  const auto children =
    EncodeValues(ctx, child_v, ListVector::GetListSize(value_v), ctx.arena);
  UnifiedVectorFormat list_data;
  value_v.ToUnifiedFormat(list_data);
  const auto entries = UnifiedVectorFormat::GetData<list_entry_t>(list_data);
  return AssembleLists(ctx, children, list_data, count, text_arena,
                       [&](idx_t idx) { return entries[idx]; });
}

static JSONTexts EncodeArrays(JSONEncodeContext& ctx, Vector& value_v,
                              idx_t count, ArenaAllocator& text_arena) {
  value_v.Flatten();
  auto& child_v = ArrayVector::GetChildMutable(value_v);
  const auto array_size = ArrayType::GetSize(value_v.GetType());
  const auto children =
    EncodeValues(ctx, child_v, count * array_size, ctx.arena);
  UnifiedVectorFormat array_data;
  value_v.ToUnifiedFormat(array_data);
  return AssembleLists(
    ctx, children, array_data, count, text_arena,
    [&](idx_t idx) { return list_entry_t(idx * array_size, array_size); });
}

static JSONTexts EncodeMapKeys(JSONEncodeContext& ctx, Vector& value_v,
                               idx_t count) {
  switch (value_v.GetType().id()) {
    case LogicalTypeId::DATE:
      return EncodeDates(ctx, value_v, count, ctx.arena);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
      return EncodeTimestamps(ctx, value_v, count, ctx.arena);
    case LogicalTypeId::TIMESTAMP_NS:
      return EncodeTimestampsNS(ctx, value_v, count, ctx.arena);
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return EncodeTimestampsTZ(ctx, value_v, count, ctx.arena);
    default:
      return EncodeCastStrings(ctx, value_v, count, ctx.arena);
  }
}

static JSONTexts EncodeMaps(JSONEncodeContext& ctx, Vector& value_v,
                            idx_t count, ArenaAllocator& text_arena) {
  const auto entry_count = ListVector::GetListSize(value_v);
  const auto keys =
    EncodeMapKeys(ctx, MapVector::GetKeys(value_v), entry_count);
  const auto values =
    EncodeValues(ctx, MapVector::GetValues(value_v), entry_count, ctx.arena);
  UnifiedVectorFormat map_data;
  value_v.ToUnifiedFormat(map_data);
  const auto entries = UnifiedVectorFormat::GetData<list_entry_t>(map_data);
  JSONTextsWriter texts(ctx.arena, text_arena, count, count * 4);
  for (idx_t i = 0; i < count; i++) {
    const auto idx = map_data.sel->get_index(i);
    if (!map_data.validity.RowIsValid(idx)) {
      texts.EndRow(i, WriteNull(texts.Reserve(4)));
      continue;
    }
    const auto& entry = entries[idx];
    const auto end = entry.offset + entry.length;
    auto out =
      texts.Reserve(2 + 2 * entry.length + keys.Bytes(entry.offset, end) +
                    values.Bytes(entry.offset, end));
    *out++ = '{';
    bool first = true;
    for (idx_t k = entry.offset; k < end; k++) {
      const auto key = keys.Begin(k);
      if (*key != '"') {
        continue;
      }
      if (!first) {
        *out++ = ',';
      }
      first = false;
      out = CopyText(out, key, keys.Length(k));
      *out++ = ':';
      out = CopyText(out, values.Begin(k), values.Length(k));
    }
    *out++ = '}';
    texts.EndRow(i, out);
  }
  return texts.Texts();
}

static JSONTexts EncodeUnions(JSONEncodeContext& ctx, Vector& value_v,
                              idx_t count, ArenaAllocator& text_arena) {
  const auto& type = value_v.GetType();
  std::vector<JSONMember> members(UnionType::GetMemberCount(type));
  for (idx_t m = 0; m < members.size(); m++) {
    members[m].texts =
      EncodeValues(ctx, UnionVector::GetMember(value_v, m), count, ctx.arena);
    members[m].key = EncodeKey(
      ctx, UnionType::GetMemberName(type, m).GetIdentifierName(), true);
  }
  UnifiedVectorFormat value_data;
  value_v.ToUnifiedFormat(value_data);
  UnifiedVectorFormat tag_data;
  UnionVector::GetTags(value_v).ToUnifiedFormat(tag_data);
  const auto tags = UnifiedVectorFormat::GetData<union_tag_t>(tag_data);
  JSONTextsWriter texts(ctx.arena, text_arena, count, count * 4);
  for (idx_t i = 0; i < count; i++) {
    if (!value_data.validity.RowIsValid(value_data.sel->get_index(i))) {
      texts.EndRow(i, WriteNull(texts.Reserve(4)));
      continue;
    }
    const auto tag_idx = tag_data.sel->get_index(i);
    if (!tag_data.validity.RowIsValid(tag_idx)) {
      texts.EndRow(i, AppendText(texts.Reserve(2), "{}"));
      continue;
    }
    const auto& member = members[tags[tag_idx]];
    auto out = texts.Reserve(2 + member.key.size() + member.texts.Length(i));
    *out++ = '{';
    out = CopyText(out, member.key.data(), member.key.size());
    out = CopyText(out, member.texts.Begin(i), member.texts.Length(i));
    *out++ = '}';
    texts.EndRow(i, out);
  }
  return texts.Texts();
}

static JSONTexts EncodeValues(JSONEncodeContext& ctx, Vector& value_v,
                              idx_t count, ArenaAllocator& text_arena) {
  const auto& type = value_v.GetType();
  if (EncodesAsValueText(ctx, type)) {
    return EncodeValueTexts(ctx, value_v, count, text_arena);
  }
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
      return EncodeNulls(ctx, count, text_arena);
    case LogicalTypeId::VARCHAR:
      return EncodeJSONStrings(ctx, value_v, count, text_arena);
    case LogicalTypeId::STRUCT:
      return EncodeStructs(ctx, value_v, count, text_arena);
    case LogicalTypeId::TUPLE:
      return EncodeTuples(ctx, value_v, count, text_arena);
    case LogicalTypeId::MAP:
      return EncodeMaps(ctx, value_v, count, text_arena);
    case LogicalTypeId::LIST:
      return EncodeLists(ctx, value_v, count, text_arena);
    case LogicalTypeId::UNION:
      return EncodeUnions(ctx, value_v, count, text_arena);
    case LogicalTypeId::ARRAY:
      return EncodeArrays(ctx, value_v, count, text_arena);
    case LogicalTypeId::DATE:
      return EncodeDates(ctx, value_v, count, text_arena);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_SEC:
      return EncodeTimestamps(ctx, value_v, count, text_arena);
    case LogicalTypeId::TIMESTAMP_NS:
      return EncodeTimestampsNS(ctx, value_v, count, text_arena);
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return EncodeTimestampsTZ(ctx, value_v, count, text_arena);
    case LogicalTypeId::BIT:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::ENUM:
      return EncodeCastStrings(ctx, value_v, count, text_arena);
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      if (ctx.options.geometry_format == JSONGeometryFormat::GEOJSON) {
        return EncodeGeoJSON(ctx, value_v, count, text_arena);
      }
      return EncodeCastStrings(ctx, value_v, count, text_arena);
    case LogicalTypeId::BIGNUM: {
      Vector string_vector(LogicalTypeId::VARCHAR, count);
      VectorOperations::DefaultCast(value_v, string_vector, count);
      return EncodeRawStrings(ctx, string_vector, count, text_arena);
    }
    case LogicalTypeId::VARIANT: {
      Vector json_vector(LogicalType::JSON(), count);
      VectorOperations::DefaultCast(value_v, json_vector, count);
      return EncodeJSONStrings(ctx, json_vector, count, text_arena);
    }
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::UUID:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::INVALID:
    case LogicalTypeId::UNKNOWN:
    case LogicalTypeId::ANY:
    case LogicalTypeId::TEMPLATE:
    case LogicalTypeId::UNBOUND:
    case LogicalTypeId::TYPE:
    case LogicalTypeId::CHAR:
    case LogicalTypeId::STRING_LITERAL:
    case LogicalTypeId::INTEGER_LITERAL:
    case LogicalTypeId::POINTER:
    case LogicalTypeId::VALIDITY:
    case LogicalTypeId::TABLE:
    case LogicalTypeId::LAMBDA:
      break;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Unsupported type arrived at JSON create function"));
}

static string_t TextString(const JSONTexts& texts, idx_t row) {
  const auto size = texts.Length(row);
  if (size > string_t::MAX_STRING_SIZE) {
    string_t::ThrowTooLarge(size);
  }
  return string_t(texts.Begin(row), UnsafeNumericCast<uint32_t>(size));
}

static void WriteTexts(const JSONTexts& texts, idx_t count, Vector& result) {
  auto objects = FlatVector::GetDataMutable<string_t>(result);
  for (idx_t i = 0; i < count; i++) {
    objects[i] = TextString(texts, i);
  }
}

static void ObjectFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  const auto options = ClientFormatOptions(state.GetContext());
  JSONEncodeContext ctx(lstate, options);

  const idx_t count = args.size();
  const idx_t pair_count = args.data.size() / 2;
  std::vector<UnifiedVectorFormat> keys(pair_count);
  std::vector<std::string_view> constant_keys(pair_count);
  std::vector<JSONTexts> values(pair_count);
  for (idx_t p = 0; p < pair_count; p++) {
    auto& key_vector = args.data[p * 2];
    key_vector.ToUnifiedFormat(keys[p]);
    if (count != 0 &&
        key_vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(key_vector)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("JSON key cannot be NULL"));
      }
      const auto& key = ConstantVector::GetData<string_t>(key_vector)[0];
      constant_keys[p] =
        EncodeKey(ctx, std::string_view(key.GetData(), key.GetSize()), p == 0);
    }
    values[p] = EncodeValues(ctx, args.data[p * 2 + 1], count, ctx.arena);
  }
  JSONTextsWriter texts(ctx.arena, StringVector::GetStringAllocator(result),
                        count, count * 2);
  for (idx_t i = 0; i < count; i++) {
    idx_t size = 2;
    for (idx_t p = 0; p < pair_count; p++) {
      size += values[p].Length(i);
      if (!constant_keys[p].empty()) {
        size += constant_keys[p].size();
        continue;
      }
      const auto key_idx = keys[p].sel->get_index(i);
      if (!keys[p].validity.RowIsValid(key_idx)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        ERR_MSG("JSON key cannot be NULL"));
      }
      const auto key_size =
        UnifiedVectorFormat::GetData<string_t>(keys[p])[key_idx].GetSize();
      size += JSONStringWriter::MaxStringLength(key_size) + 2;
    }
    auto out = texts.Reserve(size);
    *out++ = '{';
    for (idx_t p = 0; p < pair_count; p++) {
      if (!constant_keys[p].empty()) {
        out = CopyText(out, constant_keys[p].data(), constant_keys[p].size());
        out = CopyText(out, values[p].Begin(i), values[p].Length(i));
        continue;
      }
      if (p > 0) {
        *out++ = ',';
      }
      const auto& key = UnifiedVectorFormat::GetData<string_t>(
        keys[p])[keys[p].sel->get_index(i)];
      out = JSONStringWriter::WriteCheckedKey(
        out, std::string_view(key.GetData(), key.GetSize()), JSON_CREATE_FLAGS);
      out = CopyText(out, values[p].Begin(i), values[p].Length(i));
    }
    *out++ = '}';
    texts.EndRow(i, out);
  }
  WriteTexts(texts.Texts(), count, result);
}

static void ArrayFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  const auto options = ClientFormatOptions(state.GetContext());
  JSONEncodeContext ctx(lstate, options);

  const idx_t count = args.size();
  std::vector<JSONMember> members(args.data.size());
  for (idx_t m = 0; m < members.size(); m++) {
    members[m].texts = EncodeValues(ctx, args.data[m], count, ctx.arena);
    members[m].key = std::string_view(JSON_COMMA, m == 0 ? 0 : 1);
  }
  const auto texts = AssembleMembers(ctx, members, count, '[', ']', nullptr,
                                     StringVector::GetStringAllocator(result));
  WriteTexts(texts, count, result);
}

static void ToJSONFunctionInternal(Vector& input, const idx_t count,
                                   Vector& result,
                                   JSONFunctionLocalState& lstate,
                                   const JSONCopyFormatOptions& options) {
  const bool constant = input.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const auto rows = constant ? std::min<idx_t>(count, 1) : count;
  JSONEncodeContext ctx(lstate, options);
  const auto texts =
    EncodeValues(ctx, input, rows, StringVector::GetStringAllocator(result));

  auto objects = FlatVector::GetDataMutable<string_t>(result);
  auto& result_validity = FlatVector::ValidityMutable(result);
  UnifiedVectorFormat input_data;
  input.ToUnifiedFormat(input_data);
  for (idx_t i = 0; i < rows; i++) {
    if (input_data.validity.RowIsValid(input_data.sel->get_index(i))) {
      objects[i] = TextString(texts, i);
    } else {
      result_validity.SetInvalid(i);
    }
  }

  if (constant || count == 1) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

static void ToJSONFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  auto options = ClientFormatOptions(state.GetContext());

  ToJSONFunctionInternal(args.data[0], args.size(), result, lstate, options);
}

static void JSONCopyToJSONFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<JSONCopyToJSONFunctionData>(*func_expr.BindInfo());
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  auto options = info.GetFormatOptions(state.GetContext());

  ToJSONFunctionInternal(args.data[0], args.size(), result, lstate, options);
}

static JSONTexts EncodeBoxes(JSONEncodeContext& ctx, const Vector& shapes,
                             idx_t count) {
  const irs::geo::GeometryRows rows{shapes};
  JSONTextsWriter texts(ctx.arena, ctx.arena, count, count * 64);
  std::string box;
  for (idx_t i = 0; i < count; i++) {
    box.clear();
    if (rows.IsValid(i)) {
      irs::geo::AppendBox({rows, i}, NumberText::ALL_DECIMALS, box);
    }
    texts.EndRow(i, WriteVerbatim(texts, box));
  }
  return texts.Texts();
}

class FeatureWriter {
 public:
  FeatureWriter(JSONEncodeContext& ctx, const FeatureColumns& columns,
                Vector& rows, idx_t count, int decimals, bool with_boxes) {
    rows.ToUnifiedFormat(_rows);
    auto& entries = StructVector::GetEntries(rows);
    if (columns.id.IsValid()) {
      _ids =
        EncodeValues(ctx, entries[columns.id.GetIndex()], count, ctx.arena);
    }
    if (columns.geometry.IsValid()) {
      const auto& shapes = entries[columns.geometry.GetIndex()];
      _shapes = EncodeGeoJSON(ctx, shapes, count, ctx.arena, decimals);
      if (with_boxes) {
        _boxes = EncodeBoxes(ctx, shapes, count);
      }
    }
    std::vector<JSONMember> members(columns.properties.size());
    for (idx_t m = 0; m < members.size(); m++) {
      const auto property = columns.properties[m];
      members[m].texts = EncodeValues(ctx, entries[property], count, ctx.arena);
      members[m].key = EncodeKey(
        ctx,
        StructType::GetChildName(rows.GetType(), property).GetIdentifierName(),
        m == 0);
    }
    _properties =
      AssembleMembers(ctx, members, count, '{', '}', nullptr, ctx.arena);
  }

  bool IsValid(idx_t row) const {
    return _rows.validity.RowIsValid(_rows.sel->get_index(row));
  }

  idx_t MaxSize(idx_t row) const {
    constexpr idx_t kFrame = 64;
    const auto size_of = [&](const JSONTexts& texts) {
      return texts.offsets ? texts.Length(row) : 0;
    };
    return kFrame + size_of(_ids) + size_of(_shapes) + size_of(_boxes) +
           size_of(_properties);
  }

  char* Write(idx_t row, char* out) const {
    const auto copy = [&](const JSONTexts& texts) {
      out = CopyText(out, texts.Begin(row), texts.Length(row));
    };
    out = AppendText(out, "{\"type\":\"Feature\"");
    if (_ids.offsets) {
      out = AppendText(out, ",\"id\":");
      copy(_ids);
    }
    out = AppendText(out, ",\"geometry\":");
    if (_shapes.offsets) {
      copy(_shapes);
    } else {
      out = WriteNull(out);
    }
    if (_boxes.offsets && _boxes.Length(row) != 0) {
      *out++ = ',';
      copy(_boxes);
    }
    out = AppendText(out, ",\"properties\":");
    copy(_properties);
    *out++ = '}';
    return out;
  }

 private:
  UnifiedVectorFormat _rows;
  JSONTexts _ids;
  JSONTexts _shapes;
  JSONTexts _boxes;
  JSONTexts _properties;
};

void JSONFunctions::WriteGeoJSONCopyRows(ClientContext& context,
                                         const FunctionData& geojson,
                                         JSONFunctionLocalState& lstate,
                                         Vector& payload, idx_t count,
                                         std::string_view separator,
                                         message::Buffer& out) {
  if (count == 0) {
    return;
  }
  lstate.arena.Reset();
  auto& info = downCast<JSONCopyToGeoJSONFunctionData>(geojson);
  auto options = info.formats->GetFormatOptions(context);
  options.geometry_format = JSONGeometryFormat::GEOJSON;
  JSONEncodeContext ctx(lstate, options);
  const FeatureWriter features{ctx,
                               info.columns,
                               payload,
                               count,
                               NumberText::ALL_DECIMALS,
                               info.write_bbox};
  idx_t total = STRING_COPY_SLACK;
  for (idx_t i = 0; i < count; i++) {
    total += separator.size() + (features.IsValid(i) ? features.MaxSize(i) : 0);
  }
  message::Writer writer(out);
  writer.Write(total, [&](uint8_t* data) {
    auto cursor = char_ptr_cast(data);
    for (idx_t i = 0; i < count; i++) {
      memcpy(cursor, separator.data(), separator.size());
      cursor += separator.size();
      if (features.IsValid(i)) {
        cursor = features.Write(i, cursor);
      }
    }
    return static_cast<size_t>(cursor - char_ptr_cast(data));
  });
  writer.Commit(false);
}

namespace {

struct RowAsGeoJSONData final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<RowAsGeoJSONData>(*this);
  }
  bool Equals(const FunctionData& other) const final {
    const auto& data = downCast<RowAsGeoJSONData>(other);
    return columns == data.columns && decimals == data.decimals &&
           pretty == data.pretty;
  }

  FeatureColumns columns;
  int32_t decimals = 0;
  bool pretty = false;
};

void RowAsGeoJSON(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& info = downCast<RowAsGeoJSONData>(
    *downCast<BoundFunctionExpression>(state.expr).BindInfo());
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  const auto options = ClientFormatOptions(state.GetContext());
  JSONEncodeContext ctx(lstate, options);
  auto& rows = args.data[0];
  const bool constant = rows.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const auto count = constant ? std::min<idx_t>(args.size(), 1) : args.size();
  const FeatureWriter features{ctx,   info.columns,  rows,
                               count, info.decimals, /*with_boxes=*/false};
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    total += features.MaxSize(i);
  }
  auto& arena =
    info.pretty ? ctx.arena : StringVector::GetStringAllocator(result);
  JSONTextsWriter texts(ctx.arena, arena, count, total);
  for (idx_t i = 0; i < count; i++) {
    texts.EndRow(i, features.IsValid(i)
                      ? features.Write(i, texts.Reserve(features.MaxSize(i)))
                      : texts.At());
  }
  JSONStringWriter pretty(JSONCommon::WRITE_PRETTY_FLAG);
  auto objects = FlatVector::GetDataMutable<string_t>(result);
  auto& validity = FlatVector::ValidityMutable(result);
  for (idx_t i = 0; i < count; i++) {
    if (!features.IsValid(i)) {
      validity.SetInvalid(i);
      continue;
    }
    objects[i] = TextString(texts.Texts(), i);
    if (info.pretty) {
      objects[i] =
        JSONCommon::WriteDocument(ctx.parser, objects[i], pretty, result);
    }
  }
  if (constant) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
  }
}

Value ConstantOption(BindScalarFunctionInput& input, idx_t argument) {
  const auto& expression = *input.GetArguments()[argument];
  if (expression.HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (!expression.IsFoldable()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), CURSOR_POS(expression),
      ERR_MSG("ST_AsGeoJSON: only the row can change from row to row"));
  }
  return ExpressionExecutor::EvaluateScalar(input.GetClientContext(),
                                            expression);
}

std::unique_ptr<FunctionData> BindRowAsGeoJSON(BindScalarFunctionInput& input) {
  auto& row = input.GetArguments()[0];
  if (row->HasParameter()) {
    throw irs::ParameterNotResolved{};
  }
  if (!StructType::IsStruct(row->GetReturnType())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH), CURSOR_POS(*row),
                    ERR_MSG("ST_AsGeoJSON takes a shape or a row, not ",
                            row->GetReturnType().ToString()));
  }
  NameFields(input);
  const auto& type = row->GetReturnType();
  const auto column_named = [&](idx_t argument,
                                const char* what) -> optional_idx {
    const auto name = ConstantOption(input, argument);
    if (name.IsNull() || StringValue::Get(name).empty()) {
      return {};
    }
    const auto found = FindField(type, StringValue::Get(name));
    if (!found) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("ST_AsGeoJSON: the row has no ", what,
                              " column \"", StringValue::Get(name), "\""));
    }
    return found.position;
  };
  auto geometry = column_named(1, "geometry");
  const auto& fields = StructType::GetChildTypes(type);
  if (!geometry.IsValid()) {
    const auto first = absl::c_find_if(
      fields, [](const auto& field) { return GeoType::IsGeo(field.second); });
    if (first != fields.end()) {
      geometry = static_cast<idx_t>(first - fields.begin());
    }
  }
  if (!geometry.IsValid() ||
      !GeoType::IsGeo(fields[geometry.GetIndex()].second)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN), CURSOR_POS(*row),
                    ERR_MSG("ST_AsGeoJSON: the row has no geometry column"));
  }
  auto data = std::make_unique<RowAsGeoJSONData>();
  data->columns = FeatureColumns::Of(type, geometry, column_named(4, "id"));
  data->decimals = std::max(ConstantOption(input, 2).GetValue<int32_t>(), 0);
  data->pretty = ConstantOption(input, 3).GetValue<bool>();
  return data;
}

}  // namespace

ScalarFunction JSONFunctions::GetRowAsGeoJSONFunction() {
  constexpr int32_t kDecimals = 9;
  ScalarFunction function({}, LogicalType::JSON(), RowAsGeoJSON,
                          BindRowAsGeoJSON, nullptr,
                          JSONFunctionLocalState::Init);
  function.GetSignature()
    .AddParameter("r", LogicalType::ANY)
    .AddParameter("geom_column", LogicalType::VARCHAR, Value{""})
    .AddParameter("maxdecimaldigits", LogicalType::INTEGER,
                  Value::INTEGER(kDecimals))
    .AddParameter("pretty_bool", LogicalType::BOOLEAN, Value::BOOLEAN(false))
    .AddParameter("id_column", LogicalType::VARCHAR, Value{""});
  function.SetFallible();
  return function;
}

//! Look up a column that the user named in a COPY option
static optional_idx FindGeoJSONColumn(
  std::span<const std::pair<Identifier, LogicalType>> child_types,
  const std::string& name, const char* option_name) {
  const auto found = FindListed(
    child_types, name,
    [](const auto& child) -> std::string_view { return child.first; });
  if (found) {
    return found.position;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                  ERR_MSG("COPY ... TO ... (FORMAT GEOJSON) option ",
                          option_name, " refers to column \"", name,
                          "\", which is not being written. Available columns: ",
                          absl::StrJoin(std::views::keys(child_types), ", ",
                                        IdentifierNameFormatter())));
}

std::unique_ptr<FunctionData> JSONFunctions::BindGeoJSONCopy(
  ClientContext& context, const LogicalType& payload_type,
  optional_ptr<const std::string> geometry_column,
  optional_ptr<const std::string> id_column, bool write_bbox,
  const std::string& date_format, const std::string& timestamp_format) {
  auto& child_types = StructType::GetChildTypes(payload_type);

  // GEOMETRY_COLUMN selects the feature geometry, defaulting to the first
  // GEOMETRY column
  optional_idx geometry_index;
  if (geometry_column) {
    if (!geometry_column->empty()) {
      geometry_index =
        FindGeoJSONColumn(child_types, *geometry_column, "GEOMETRY_COLUMN");
      if (!GeoType::IsGeo(child_types[geometry_index.GetIndex()].second)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("COPY ... TO ... (FORMAT GEOJSON) option GEOMETRY_COLUMN "
                  "refers to column \"",
                  *geometry_column, "\", which has type ",
                  child_types[geometry_index.GetIndex()].second.ToString(),
                  " instead of GEOMETRY"));
      }
    }
  } else {
    for (idx_t i = 0; i < child_types.size(); i++) {
      if (GeoType::IsGeo(child_types[i].second)) {
        geometry_index = i;
        break;
      }
    }
    if (!geometry_index.IsValid()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("COPY ... TO ... (FORMAT GEOJSON) requires a GEOMETRY column, "
                "but none of the columns being written has type GEOMETRY.\n "
                "Use GEOMETRY_COLUMN NULL to write features without a geometry "
                "instead."));
    }
  }

  // ID_COLUMN selects the Feature-level "id", defaulting to a column named "id"
  // if there is one, so that a GeoJSON file read by DuckDB round-trips without
  // needing the option
  optional_idx id_index;
  if (id_column) {
    if (!id_column->empty()) {
      id_index = FindGeoJSONColumn(child_types, *id_column, "ID_COLUMN");
    }
  } else if (const auto found = FindField(payload_type, "id")) {
    id_index = found.position;
  }
  if (geometry_index.IsValid() && id_index.IsValid() &&
      geometry_index.GetIndex() == id_index.GetIndex()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("COPY ... TO ... (FORMAT GEOJSON) cannot write the same column "
              "as both the geometry and the Feature id"));
  }

  return std::make_unique<JSONCopyToGeoJSONFunctionData>(
    CreateJSONCopyFormats(context, date_format, timestamp_format),
    FeatureColumns::Of(payload_type, geometry_index, id_index), write_bbox);
}

static void JSONCopyToJSONSerialize(Serializer& serializer,
                                    optional_ptr<FunctionData> bind_data,
                                    const BoundScalarFunction&) {
  if (!bind_data) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG(JSON_COPY_TO_JSON_INTERNAL_NAME,
                            " is missing bind data during serialization"));
  }
  auto& data = downCast<JSONCopyToJSONFunctionData>(*bind_data);
  serializer.WriteProperty(100, "has_date_format", data.has_date_format);
  serializer.WriteProperty(101, "date_format", data.date_format_string);
  serializer.WriteProperty(102, "has_timestamp_format",
                           data.has_timestamp_format);
  serializer.WriteProperty(103, "timestamp_format",
                           data.timestamp_format_string);
}

static std::unique_ptr<FunctionData> JSONCopyToJSONDeserialize(
  Deserializer& deserializer, BoundScalarFunction& function) {
  auto has_date_format =
    deserializer.ReadProperty<bool>(100, "has_date_format");
  auto date_format_string =
    deserializer.ReadProperty<std::string>(101, "date_format");
  auto has_timestamp_format =
    deserializer.ReadProperty<bool>(102, "has_timestamp_format");
  auto timestamp_format_string =
    deserializer.ReadProperty<std::string>(103, "timestamp_format");

  auto& arguments = function.GetArguments();
  if (arguments.size() != 3) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(JSON_COPY_TO_JSON_INTERNAL_NAME,
              " must have exactly three arguments during deserialization"));
  }

  auto& context = deserializer.Get<ClientContext&>();
  return CreateJSONCopyToJSONFunctionData(
    context, has_date_format, std::move(date_format_string),
    has_timestamp_format, std::move(timestamp_format_string));
}

LogicalType JSONFunctions::GetJSONCopyPayloadType(const LogicalType& type) {
  return GetJSONType(CastFunctionSet::Get(), type, JSONFor::FILE);
}

std::unique_ptr<FunctionData> JSONFunctions::BindJSONCopyFormats(
  ClientContext& context, const std::string& date_format,
  const std::string& timestamp_format) {
  return CreateJSONCopyFormats(context, date_format, timestamp_format);
}

void JSONFunctions::WriteJSONCopyRows(ClientContext& context,
                                      const FunctionData& formats,
                                      JSONFunctionLocalState& lstate,
                                      Vector& payload, idx_t count,
                                      std::string_view separator,
                                      message::Buffer& out) {
  if (count == 0) {
    return;
  }
  lstate.arena.Reset();
  const auto options =
    downCast<JSONCopyToJSONFunctionData>(formats).GetFormatOptions(context);
  JSONEncodeContext ctx(lstate, options);
  std::vector<JSONMember> members;
  EncodeStructMembers(ctx, payload, count, members);
  JSONMemberColumns member_columns(ctx, members, count);
  const auto before = absl::StrCat(separator, "{");
  TextRowShape shape;
  shape.before = before;
  shape.after = "}";
  TextRows rows;
  rows.Measure(member_columns.columns, 0, count, shape);
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    total += rows.RowSize(i);
  }
  message::Writer writer(out);
  writer.Write(total, [&](uint8_t* data) {
    return rows.Write(member_columns.columns, shape, 0, count,
                      reinterpret_cast<char*>(data));
  });
  writer.Commit(false);
}

ScalarFunctionSet JSONFunctions::GetObjectFunction() {
  ScalarFunction fun("json_object", {}, LogicalType::JSON(), ObjectFunction,
                     JSONObjectBind, nullptr, JSONFunctionLocalState::Init);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  // throws if a key is NULL
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

ScalarFunctionSet JSONFunctions::GetArrayFunction() {
  ScalarFunction fun("json_array", {}, LogicalType::JSON(), ArrayFunction,
                     JSONArrayBind, nullptr, JSONFunctionLocalState::Init);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

ScalarFunctionSet JSONFunctions::GetToJSONFunction() {
  ScalarFunction fun("to_json", {}, LogicalType::JSON(), ToJSONFunction,
                     ToJSONBind, nullptr, JSONFunctionLocalState::Init);
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

ScalarFunction JSONFunctions::GetJSONCopyToJSONFunction() {
  ScalarFunction fun(
    JSON_COPY_TO_JSON_INTERNAL_NAME,
    {LogicalType::ANY, LogicalType::VARCHAR, LogicalType::VARCHAR},
    LogicalType::JSON(), JSONCopyToJSONFunction, JSONCopyToJSONBind, nullptr,
    JSONFunctionLocalState::Init);
  fun.GetSignature().GetParameter(0).SetName("value");
  fun.GetSignature().GetParameter(1).SetName("date_format");
  fun.GetSignature().GetParameter(2).SetName("timestamp_format");
  fun.SetFallible();
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetSerializeCallback(JSONCopyToJSONSerialize);
  fun.SetDeserializeCallback(JSONCopyToJSONDeserialize);
  return fun;
}

ScalarFunctionSet JSONFunctions::GetArrayToJSONFunction() {
  ScalarFunction fun("array_to_json", {}, LogicalType::JSON(), ToJSONFunction,
                     ArrayToJSONBind, nullptr, JSONFunctionLocalState::Init);
  fun.SetFallible();
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  return ScalarFunctionSet(fun);
}

ScalarFunctionSet JSONFunctions::GetRowToJSONFunction() {
  ScalarFunction fun("row_to_json", {}, LogicalType::JSON(), ToJSONFunction,
                     RowToJSONBind, nullptr, JSONFunctionLocalState::Init);
  fun.SetFallible();
  fun.GetSignature().AddArgs("args", LogicalType::ANY);
  return ScalarFunctionSet(fun);
}

struct NestedToJSONCastData : public BoundCastData {
 public:
  NestedToJSONCastData(optional_ptr<ClientContext> client,
                       LogicalType json_type, BoundCastInfo json_type_cast)
    : client(client),
      json_type(std::move(json_type)),
      json_type_cast(std::move(json_type_cast)) {}

  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<NestedToJSONCastData>(client, json_type,
                                                  json_type_cast.Copy());
  }

 public:
  optional_ptr<ClientContext> client;
  LogicalType json_type;
  BoundCastInfo json_type_cast;
};

struct NestedToJSONLocalState : public JSONFunctionLocalState {
  using JSONFunctionLocalState::JSONFunctionLocalState;

  std::unique_ptr<FunctionLocalState> json_type_cast_state;
};

static std::unique_ptr<FunctionLocalState> InitNestedToJSONLocalState(
  CastLocalStateParameters& parameters) {
  auto result =
    parameters.context
      ? std::make_unique<NestedToJSONLocalState>(*parameters.context)
      : std::make_unique<NestedToJSONLocalState>(Allocator::DefaultAllocator());
  auto& json_type_cast =
    downCast<NestedToJSONCastData>(*parameters.cast_data).json_type_cast;
  if (json_type_cast.HasFunction() && json_type_cast.HasInitLocalState()) {
    CastLocalStateParameters json_type_parameters(parameters,
                                                  json_type_cast.GetCastData());
    result->json_type_cast_state =
      json_type_cast.InitLocalState(json_type_parameters);
  }
  return std::move(result);
}

static bool AnyToJSONCast(Vector& source, Vector& result, idx_t count,
                          CastParameters& parameters) {
  auto& lstate = downCast<NestedToJSONLocalState>(*parameters.local_state);
  lstate.arena.Reset();
  auto& cast_data = downCast<NestedToJSONCastData>(*parameters.cast_data);

  JSONCopyFormatOptions options;
  options.context = cast_data.client;
  if (cast_data.client) {
    options.geometry_format = ClientGeometryFormat(*cast_data.client);
  }
  if (!cast_data.json_type_cast.HasFunction()) {
    ToJSONFunctionInternal(source, count, result, lstate, options);
    return true;
  }
  Vector json_typed(cast_data.json_type, count);
  CastParameters json_type_parameters(parameters,
                                      cast_data.json_type_cast.GetCastData(),
                                      lstate.json_type_cast_state);
  const auto success = cast_data.json_type_cast.Cast(source, json_typed, count,
                                                     json_type_parameters);
  ToJSONFunctionInternal(json_typed, count, result, lstate, options);
  return success;
}

static BoundCastInfo AnyToJSONCastBind(BindCastInput& input,
                                       const LogicalType& source,
                                       const LogicalType& target) {
  auto json_type = GetJSONType(input.function_set, source, JSONFor::SQL);
  BoundCastInfo json_type_cast(nullptr);
  if (TypeVisitor::Contains(source, [&](const LogicalType& type) {
        return HasOwnJSONCast(input.function_set, type) ||
               IsWrittenAsText(type, JSONFor::SQL);
      })) {
    json_type_cast = input.GetCastFunction(source, json_type);
  }
  return BoundCastInfo(
    AnyToJSONCast,
    std::make_unique<NestedToJSONCastData>(input.context, std::move(json_type),
                                           std::move(json_type_cast)),
    InitNestedToJSONLocalState);
}

void JSONFunctions::RegisterJSONCreateCastFunctions(BuiltinFunctions& loader) {
  // Anything can be cast to JSON
  for (const auto& type : LogicalType::AllTypes()) {
    if (type.id() == LogicalTypeId::VARCHAR) {
      // We skip this one here as it's handled in json_functions.cpp
      continue;
    }
    const auto source_type = [&] -> LogicalType {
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
    // We prefer going to JSON over going to VARCHAR if a function can do either
    static constexpr int64_t kCostBelowText = 148;
    const auto to_text = CastFunctionSet::Get().ImplicitCastCost(
      source_type, LogicalType::VARCHAR);
    const auto source_to_json_cost =
      to_text < 0 ? kCostBelowText : std::max<int64_t>(to_text - 1, 0);
    loader.AddCastFunction(source_type, LogicalType::JSON(), AnyToJSONCastBind,
                           source_to_json_cost);
  }
}

}  // namespace duckdb
