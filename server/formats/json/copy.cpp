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

#include <absl/strings/match.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/copy/rows_writer.hpp"
#include "server/formats/encoding/encode.hpp"
#include "server/formats/json/scan.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/scalar/json/functions.hpp"
#include "server/function/scalar/json/transform.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref/subquery.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/operator/copy_to_file.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

//! JSON and GeoJSON share the same COPY implementation, differing only in the
//! per-row payload expression and in how the file is wrapped (a JSON array vs a
//! GeoJSON FeatureCollection)
enum class JSONCopyToFormat {
  JSON,
  GEOJSON,
};

static const char* GetJSONCopyFormatName(const JSONCopyToFormat format) {
  return format == JSONCopyToFormat::GEOJSON ? "GEOJSON" : "JSON";
}

static void ThrowJSONCopyParameterException(const JSONCopyToFormat format,
                                            const Identifier& option_name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
    ERR_MSG("COPY (FORMAT ", GetJSONCopyFormatName(format), ") parameter ",
            SQLQuotedIdentifier::ToString(option_name),
            " expects a single argument."));
}

static void ThrowJSONCopyNullException(const JSONCopyToFormat format,
                                       const Identifier& option_name) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
    ERR_MSG("COPY (FORMAT ", GetJSONCopyFormatName(format), ") parameter ",
            SQLQuotedIdentifier::ToString(option_name), " cannot be NULL."));
}

static void ThrowJSONCopyTypeException(const JSONCopyToFormat format,
                                       const Identifier& option_name,
                                       const Value& value,
                                       const std::string& expected_type) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
    ERR_MSG("COPY (FORMAT ", GetJSONCopyFormatName(format), ") parameter ",
            SQLQuotedIdentifier::ToString(option_name), " expects a ",
            expected_type, " argument, but got ", value.type().ToString(),
            "."));
}

static const Value& GetSingleJSONCopyValue(const JSONCopyToFormat format,
                                           const Identifier& option_name,
                                           std::span<const Value> values) {
  if (values.size() != 1) {
    ThrowJSONCopyParameterException(format, option_name);
  }
  if (values.back().IsNull()) {
    ThrowJSONCopyNullException(format, option_name);
  }
  return values.back();
}

static std::string GetSingleJSONCopyString(const JSONCopyToFormat format,
                                           const Identifier& option_name,
                                           std::span<const Value> values) {
  auto& value = GetSingleJSONCopyValue(format, option_name, values);
  if (value.type().id() != LogicalTypeId::VARCHAR) {
    ThrowJSONCopyTypeException(format, option_name, value, "VARCHAR");
  }
  return StringValue::Get(value);
}

static BoundStatement CopyToJSONPlanInternal(Binder& binder,
                                             CopyStatement& stmt,
                                             const JSONCopyToFormat format) {
  static const identifier_set_t SUPPORTED_BASE_OPTIONS{
    "compression",      "compression_level",
    "encoding",         "use_tmp_file",
    "overwrite",        "overwrite_or_ignore",
    "append",           "filename_pattern",
    "file_extension",   "per_thread_output",
    "file_size_bytes",  "partition_by",
    "return_files",     "preserve_order",
    "return_stats",     "write_partition_columns",
    "write_empty_file", "hive_file_pattern"};

  auto& copy_info = *stmt.info;

  // Parse the options, creating options for the CSV writer while doing so
  std::string date_format;
  std::string timestamp_format;
  // The column-selecting GeoJSON options are three-state: unset means "use the
  // default", NULL means "explicitly none", and anything else names a column
  std::optional<std::string> geometry_column;
  std::optional<std::string> id_column;
  bool write_bbox = false;
  // Partition columns are kept as separate columns (instead of being packed
  // into the JSON object), so that the COPY writer can partition on them. By
  // default they are excluded from the written JSON, matching the behavior of
  // the other formats. WRITE_PARTITION_COLUMNS keeps them inside the JSON
  // object instead.
  std::vector<std::string> partition_columns;
  bool write_partition_columns = false;
  std::vector<Identifier> original_column_names;
  const auto is_geojson = format == JSONCopyToFormat::GEOJSON;
  const auto is_geojsonl =
    is_geojson && absl::EqualsIgnoreCase(stmt.info->format, "geojsonl");
  // GeoJSON is wrapped in a FeatureCollection by default, but newline-delimited
  // GeoJSON (geojsonl) and plain JSON are not wrapped unless ARRAY is requested
  bool array_output = is_geojson && !is_geojsonl;
  // We insert the file extension here so it works properly with
  // PER_THREAD_OUTPUT/FILE_SIZE_BYTES etc.
  identifier_map_t<std::vector<Value>> csv_copy_options{
    {"file_extension",
     {is_geojsonl ? "geojsonl" : (is_geojson ? "geojson" : "json")}}};
  for (const auto* option : CopyOptionsByName(copy_info.options)) {
    auto& [option_name, option_values] = *option;
    if (option_name == "dateformat" || option_name == "date_format") {
      date_format = ParseDateFormatOption(
        LogicalTypeId::DATE,
        GetSingleJSONCopyString(format, option_name, option_values));
    } else if (option_name == "timestampformat" ||
               option_name == "timestamp_format") {
      timestamp_format = ParseDateFormatOption(
        LogicalTypeId::TIMESTAMP,
        GetSingleJSONCopyString(format, option_name, option_values));
    } else if (option_name == "array") {
      array_output = CopyOptionBool(option_values, option_name);
    } else if (is_geojson && (option_name == "geometry_column" ||
                              option_name == "id_column")) {
      // NULL explicitly unsets these, so unlike the other options a NULL value
      // is meaningful here
      if (option_values.size() != 1) {
        ThrowJSONCopyParameterException(format, option_name);
      }
      auto& value = option_values.back();
      if (!value.IsNull() && value.type().id() != LogicalTypeId::VARCHAR) {
        ThrowJSONCopyTypeException(format, option_name, value, "VARCHAR");
      }
      // An empty string marks "explicitly none", which a column name can never
      // be
      auto& target =
        option_name == "geometry_column" ? geometry_column : id_column;
      target = value.IsNull() ? std::string() : StringValue::Get(value);
    } else if (is_geojson && option_name == "bbox") {
      write_bbox = CopyOptionBool(option_values, option_name);
    } else if (option_name == "file_extension") {
      // Since we set the file extension above, we need to override it
      csv_copy_options["file_extension"] = {
        GetSingleJSONCopyString(format, option_name, option_values)};
    } else if (option_name == "partition_by") {
      for (const auto& val : option_values) {
        if (val.IsNull()) {
          ThrowJSONCopyNullException(format, option_name);
        }
      }
      if (original_column_names.empty()) {
        auto node_copy = copy_info.select_statement->Copy();
        auto child_binder = Binder::CreateBinder(binder.context, &binder);
        auto bound = child_binder->Bind(*node_copy);
        original_column_names = bound.names;
      }
      auto converted = ConvertVectorToValue(std::vector<Value>(option_values));
      auto partition_indices =
        ParseColumnsOrdered(converted, original_column_names, option_name);
      irs::containers::ReserveMore(partition_columns, partition_indices.size());
      for (auto& partition_index : partition_indices) {
        partition_columns.emplace_back(original_column_names[partition_index]);
      }
      std::vector<Value> csv_partition_columns;
      csv_partition_columns.reserve(partition_columns.size());
      for (const auto& partition_column : partition_columns) {
        csv_partition_columns.push_back(partition_column);
      }
      csv_copy_options["partition_by"] = std::move(csv_partition_columns);
    } else if (option_name == "write_partition_columns") {
      // Handled below by keeping the partition columns inside the JSON object.
      // We do not forward this to the CSV writer, as that would write the
      // (separate) partition columns as their own JSON lines.
      write_partition_columns = CopyOptionBool(option_values, option_name);
    } else if (SUPPORTED_BASE_OPTIONS.find(option_name) !=
               SUPPORTED_BASE_OPTIONS.end()) {
      if (!option_values.empty() && option_values.back().IsNull()) {
        ThrowJSONCopyNullException(format, option_name);
      }
      // We support these base options
      csv_copy_options.insert(*option);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Unknown option for COPY ... TO ... (FORMAT ",
                              GetJSONCopyFormatName(format), "): ",
                              SQLIdentifier::ToString(option_name), "."));
    }
  }
  if (!write_partition_columns && !partition_columns.empty() &&
      partition_columns.size() == original_column_names.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("No column to write as all columns are specified "
                            "as partition columns. WRITE_PARTITION_COLUMNS "
                            "option can be used to write partition columns."));
  }

  // Run the following query to convert everything into a single JSON column,
  // then invoke the CSV writer SELECT TO_JSON(STRUCT_PACK(*COLUMNS(*))) FROM
  // <source>

  auto source_ref = std::make_unique<SubqueryRef>(
    std::make_unique<SelectStatement>(std::move(copy_info.select_statement)));

  // Build outer: SELECT TO_JSON(STRUCT_PACK(*COLUMNS(*))) FROM <source_ref>
  copy_info.select_statement = std::make_unique<SelectNode>();
  auto& select_node = downCast<SelectNode>(*copy_info.select_statement);
  select_node.from_table = std::move(source_ref);

  auto columns_star = std::make_unique<StarExpression>();
  columns_star->IsColumnsMutable() = true;
  if (!write_partition_columns) {
    // Exclude the partition columns from the JSON object - they are kept as
    // separate columns below
    for (const auto& partition_column : partition_columns) {
      columns_star->ExcludeListMutable().insert(
        QualifiedColumnName(Identifier(partition_column)));
    }
  }
  auto unpack =
    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_UNPACK);
  unpack->GetChildrenMutable().push_back(std::move(columns_star));

  std::vector<std::unique_ptr<ParsedExpression>> struct_pack_args;
  struct_pack_args.push_back(std::move(unpack));
  auto struct_pack = std::make_unique<FunctionExpression>(
    "struct_pack", std::move(struct_pack_args));

  select_node.select_list.push_back(std::move(struct_pack));

  // Keep the partition columns as separate columns so the COPY writer can
  // partition on them. The writer routes rows into the right files based on
  // these columns but does not write them to disk (WRITE_PARTITION_COLUMNS is
  // handled above by keeping the columns inside the JSON object instead).
  irs::containers::ReserveMore(select_node.select_list,
                               partition_columns.size());
  for (const auto& partition_column : partition_columns) {
    select_node.select_list.push_back(
      std::make_unique<ColumnRefExpression>(Identifier(partition_column)));
  }

  csv_copy_options["array"] = {Value::BOOLEAN(array_output)};
  if (!date_format.empty()) {
    csv_copy_options["dateformat"] = {Value(date_format)};
  }
  if (!timestamp_format.empty()) {
    csv_copy_options["timestampformat"] = {Value(timestamp_format)};
  }
  if (is_geojson) {
    if (geometry_column) {
      csv_copy_options["geometry_column"] = {Value(*geometry_column)};
    }
    if (id_column) {
      csv_copy_options["id_column"] = {Value(*id_column)};
    }
    csv_copy_options["bbox"] = {Value::BOOLEAN(write_bbox)};
  }
  copy_info.options = std::move(csv_copy_options);
  irs::containers::FlatHashMap<std::string, CopyOption> known_options;
  Binder::AddGenericCopyOptions(known_options);
  known_options["array"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
  known_options["dateformat"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  known_options["timestampformat"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  known_options["compression"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  known_options["compression_level"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::WRITE_ONLY);
  known_options["encoding"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  if (is_geojson) {
    known_options["geometry_column"] =
      CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
    known_options["id_column"] =
      CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
    known_options["bbox"] =
      CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
  }
  binder.CheckCopyOptions(known_options, copy_info);
  auto rows_function = is_geojson ? JSONFunctions::GetGeoJSONCopyFunction()
                                  : JSONFunctions::GetJSONCopyFunction();
  rows_function.plan = nullptr;
  return binder.BindCopyTo(stmt, rows_function, CopyToType::COPY_TO_FILE);
}

static BoundStatement CopyToJSONPlan(Binder& binder, CopyStatement& stmt) {
  return CopyToJSONPlanInternal(binder, stmt, JSONCopyToFormat::JSON);
}

static BoundStatement CopyToGeoJSONPlan(Binder& binder, CopyStatement& stmt) {
  return CopyToJSONPlanInternal(binder, stmt, JSONCopyToFormat::GEOJSON);
}

//! COPY ... FROM reads through the multi-file wrapper around
//! read_single_json_file. COPY takes its columns from the target table, so the
//! reader binds every file against those columns instead of auto-detecting a
//! schema
static void SetJSONCopyFromFunction(CopyFunction& function, Identifier name) {
  function.copy_from_bind = TableFunctionMultiFileWrapper::MultiFileBindCopy;
  function.copy_from_function = JSONFunctions::GetJSONTableFunction(
    std::move(name), std::make_shared<JSONScanInfo>(
                       JSONScanType::READ_JSON, JSONFormat::AUTO_DETECT,
                       JSONRecordType::RECORDS, false));
}

namespace {

static constexpr const char* JSON_ARRAY_PREFIX = "[\n\t";
static constexpr const char* JSON_ARRAY_SUFFIX = "\n]\n";
static constexpr const char* GEOJSON_ARRAY_PREFIX =
  "{\"type\":\"FeatureCollection\",\"features\":[\n\t";
static constexpr const char* GEOJSON_ARRAY_SUFFIX = "\n]}\n";
static constexpr const char* JSON_ARRAY_SEPARATOR = ",\n\t";
static constexpr const char* JSON_LINE_SEPARATOR = "\n";

using JSONCopyRowsWriter = void (*)(ClientContext& context,
                                    const FunctionData& formats,
                                    JSONFunctionLocalState& lstate,
                                    Vector& payload, idx_t count,
                                    std::string_view separator,
                                    message::Buffer& out);

class JSONCopyEncoder final : public CopyRowsEncoder {
 public:
  JSONCopyEncoder(ClientContext& context, const FunctionData& formats,
                  std::string_view separator, JSONCopyRowsWriter write)
    : context(context),
      formats(formats),
      separator(separator),
      write(write),
      json(context) {}

  void Encode(DataChunk& chunk, message::Buffer& out) final {
    chunk.data[0].Flatten();
    write(context, formats, json, chunk.data[0], chunk.size(), separator, out);
  }

 private:
  ClientContext& context;
  const FunctionData& formats;
  std::string_view separator;
  JSONCopyRowsWriter write;
  JSONFunctionLocalState json;
};

struct JSONCopyBindData final : public CopyRowsBindData {
  std::unique_ptr<FunctionData> formats;
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;
  std::optional<int64_t> compression_level;
  std::optional<TextEncoding> encoding;
  bool geojson = false;
  bool array = false;

  std::unique_ptr<CopyRowsEncoder> MakeEncoder(
    ClientContext& context) const final {
    return std::make_unique<JSONCopyEncoder>(
      context, *formats, RowSeparator(),
      geojson ? JSONFunctions::WriteGeoJSONCopyRows
              : JSONFunctions::WriteJSONCopyRows);
  }
  void WriteHeader(ClientContext&, message::Buffer& out) const final {
    if (array) {
      message::Writer writer(out);
      writer.Write(
        std::string_view(geojson ? GEOJSON_ARRAY_PREFIX : JSON_ARRAY_PREFIX));
      writer.Commit(false);
    }
  }
  void WriteTrailer(bool rows, message::Buffer& out) const final {
    if (array || rows) {
      message::Writer writer(out);
      writer.Write(std::string_view(
        !array ? JSON_LINE_SEPARATOR
               : (geojson ? GEOJSON_ARRAY_SUFFIX : JSON_ARRAY_SUFFIX)));
      writer.Commit(false);
    }
  }
  FileCompressionType Compression() const final { return compression; }
  std::optional<int64_t> CompressionLevel() const final {
    return compression_level;
  }
  std::string_view RowSeparator() const final {
    return array ? JSON_ARRAY_SEPARATOR : JSON_LINE_SEPARATOR;
  }
  std::optional<TextEncoding> Encoding() const final { return encoding; }
};

std::unique_ptr<FunctionData> JSONCopyBindInternal(
  ClientContext& context, CopyFunctionBindInput& input,
  std::span<const LogicalType> sql_types, bool geojson) {
  if (sql_types.size() != 1 || sql_types[0].id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("COPY (FORMAT ", geojson ? "GEOJSON" : "JSON",
                            ") expects one STRUCT payload column"));
  }
  auto result = std::make_unique<JSONCopyBindData>();
  result->geojson = geojson;
  std::string date_format;
  std::string timestamp_format;
  std::optional<std::string> geometry_column;
  std::optional<std::string> id_column;
  bool write_bbox = false;
  identifier_map_t<std::vector<Value>> file_options;
  for (auto& [name, values] : input.info.options) {
    if (name == "array") {
      result->array = BooleanValue::Get(values[0]);
    } else if (name == "dateformat") {
      date_format = StringValue::Get(values[0]);
    } else if (name == "timestampformat") {
      timestamp_format = StringValue::Get(values[0]);
    } else if (geojson && name == "geometry_column") {
      geometry_column = StringValue::Get(values[0]);
    } else if (geojson && name == "id_column") {
      id_column = StringValue::Get(values[0]);
    } else if (geojson && name == "bbox") {
      write_bbox = BooleanValue::Get(values[0]);
    } else if (name == "compression" || name == "compression_level" ||
               name == "encoding") {
      file_options[name] = values;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unexpected COPY (FORMAT JSON) option ",
                              SQLQuotedIdentifier::ToString(name)));
    }
  }
  const auto options =
    ParseCopyFormatOptions(CopyFormat::CSV, false, file_options);
  CheckCopyCompression(options.compression, options.compression_level);
  result->compression = options.compression;
  result->compression_level = options.compression_level;
  result->encoding = CopyOutputEncoding(options.encoding);
  if (geojson) {
    result->formats = JSONFunctions::BindGeoJSONCopy(
      context, sql_types[0], geometry_column ? &*geometry_column : nullptr,
      id_column ? &*id_column : nullptr, write_bbox, date_format,
      timestamp_format);
  } else {
    result->formats = JSONFunctions::BindJSONCopyFormats(context, date_format,
                                                         timestamp_format);
  }
  AppendCompressionExtension(input.file_extension, result->compression);
  return std::move(result);
}

std::unique_ptr<FunctionData> JSONCopyBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>&, const std::vector<LogicalType>& sql_types) {
  return JSONCopyBindInternal(context, input, sql_types, false);
}

std::unique_ptr<FunctionData> GeoJSONCopyBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>&, const std::vector<LogicalType>& sql_types) {
  return JSONCopyBindInternal(context, input, sql_types, true);
}

std::vector<std::unique_ptr<Expression>> JSONCopySelect(
  CopyToSelectInput& input) {
  const auto option = [&](const Identifier& name) {
    const auto entry = input.options.find(name);
    return entry == input.options.end() ? std::string_view()
                                        : StringValue::Get(entry->second[0]);
  };
  const std::string_view date_format = option("dateformat");
  const std::string_view timestamp_format = option("timestampformat");
  bool changed = false;
  for (idx_t i = 0; i < input.select_list.size(); i++) {
    auto& column = input.select_list[i];
    std::unique_ptr<Expression> written;
    if (i != 0) {
      written = BindCopyTimeFormat(input.context, column, date_format,
                                   timestamp_format);
    } else if (auto type =
                 JSONFunctions::GetJSONCopyPayloadType(column->GetReturnType());
               type != column->GetReturnType()) {
      written = BoundCastExpression::AddCastToType(input.context,
                                                   std::move(column), type);
    }
    if (written) {
      column = std::move(written);
      changed = true;
    }
  }
  return changed ? std::move(input.select_list)
                 : std::vector<std::unique_ptr<Expression>>();
}

}  // namespace

CopyFunction JSONFunctions::GetGeoJSONCopyFunction() {
  CopyFunction function("geojson");
  function.extension = "geojson";

  function.plan = CopyToGeoJSONPlan;
  function.copy_to_bind = GeoJSONCopyBind;
  function.copy_to_select = JSONCopySelect;
  SetCopyRowsCallbacks(function);

  SetJSONCopyFromFunction(function, "read_json");

  return function;
}

CopyFunction JSONFunctions::GetJSONCopyFunction() {
  CopyFunction function("json");
  function.extension = "json";

  function.plan = CopyToJSONPlan;
  function.written_type = LostInExport<LogicalTypeId::VARIANT>;
  function.copy_to_bind = JSONCopyBind;
  function.copy_to_select = JSONCopySelect;
  SetCopyRowsCallbacks(function);
  SetJSONCopyFromFunction(function, "read_json");

  return function;
}

}  // namespace duckdb
