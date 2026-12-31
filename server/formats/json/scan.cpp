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

#include "server/formats/json/scan.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <functional>

#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/file_name_extensions.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/scalar/json/structure.hpp"
#include "server/function/scalar/json/transform.hpp"
#include "server/planner/bind_helpers.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {
namespace {

template<typename NAMED, typename NAME>
bool DifferOnlyInCase(const std::vector<NAMED>& named, NAME&& name) {
  case_insensitive_set_view_t seen;
  return absl::c_any_of(named, [&](const NAMED& entry) {
    return !seen.insert(name(entry).GetIdentifierName()).second;
  });
}

}  // namespace

JSONScanData::JSONScanData() {}

JSONScanData::~JSONScanData() = default;

void JSONScanData::SetKeys(const std::vector<Identifier>& names,
                           const std::vector<LogicalType>& types) {
  key_names = IdentifiersToStrings(names);
  names_differ_only_in_case =
    DifferOnlyInCase(names, std::identity{}) ||
    absl::c_any_of(types, [](const LogicalType& type) {
      return TypeVisitor::Contains(type, [](const LogicalType& nested) {
        return nested.id() == LogicalTypeId::STRUCT &&
               DifferOnlyInCase(
                 StructType::GetChildTypes(nested),
                 [](const auto& field) -> auto& { return field.first; });
      });
    });
}

static std::shared_ptr<const DateFormatMap> MakeDateFormats(
  const JSONReaderOptions& options) {
  type_id_map_t<std::vector<JSONDateFormat>> candidate_formats;
  // Initialize date_format_map if anything was specified
  if (!options.date_format.empty()) {
    DateFormatMap::AddFormat(candidate_formats, LogicalTypeId::DATE,
                             options.date_format);
  }
  if (!options.timestamp_format.empty()) {
    for (const auto type :
         {LogicalTypeId::TIMESTAMP, LogicalTypeId::TIMESTAMP_SEC,
          LogicalTypeId::TIMESTAMP_MS, LogicalTypeId::TIMESTAMP_NS,
          LogicalTypeId::TIMESTAMP_TZ, LogicalTypeId::TIMESTAMP_TZ_NS}) {
      DateFormatMap::AddFormat(candidate_formats, type,
                               options.timestamp_format);
    }
  }

  if (options.auto_detect) {
    static const type_id_map_t<std::vector<std::vector<const char*>>>
      FORMAT_TEMPLATES = {
        {LogicalTypeId::DATE,
         {{"%m-%d-%Y", "%d-%m-%Y", "%Y-%m-%d"},
          {"%m-%d-%y", "%d-%m-%y", "%y-%m-%d"}}},
        {LogicalTypeId::TIMESTAMP,
         {{"%Y-%m-%d %H:%M:%S.%f"},
          {"%m-%d-%Y %I:%M:%S %p"},
          {"%m-%d-%y %I:%M:%S %p"},
          {"%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"},
          {"%d-%m-%y %H:%M:%S", "%y-%m-%d %H:%M:%S"},
          {"%Y-%m-%dT%H:%M:%S"},
          {"%Y-%m-%dT%H:%M:%SZ"},
          {"%Y-%m-%dT%H:%M:%S.%fZ"},
          {"%Y-%m-%dT%H:%M:%S%z"},
          {"%Y-%m-%dT%H:%M:%S.%f%z"}}},
    };

    // Populate possible date/timestamp formats, assume this is consistent
    // across columns
    for (auto& kv : FORMAT_TEMPLATES) {
      const auto& logical_type = kv.first;
      if (DateFormatMap::HasFormats(candidate_formats, logical_type)) {
        continue;  // Already populated
      }
      const auto& groups = kv.second;
      for (idx_t group = 0; group < groups.size(); group++) {
        for (auto& format_string : groups[group]) {
          DateFormatMap::AddFormat(candidate_formats, logical_type,
                                   format_string, group);
        }
      }
    }
  }
  return std::make_shared<const DateFormatMap>(std::move(candidate_formats));
}

void JSONScanData::InitializeFormats() {
  static const auto DETECTED_FORMATS = MakeDateFormats({.auto_detect = true});
  const bool detects_all = options.auto_detect && options.date_format.empty() &&
                           options.timestamp_format.empty();
  date_format_map = detects_all ? DETECTED_FORMATS : MakeDateFormats(options);
}

void JSONScan::Serialize(Serializer& serializer,
                         const optional_ptr<FunctionData> bind_data_p,
                         const BoundTableFunction&) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("JSONScan Serialize not implemented"));
}

void JSONScan::TableFunctionDefaults(TableFunction& table_function) {
  table_function.GetSignature().WithTypedKwargs(
    "options", [](TypedKwargs& options) {
      options.Add("maximum_object_size", LogicalType::UINTEGER)
        .Add("ignore_errors", LogicalType::BOOLEAN)
        .Add("strict", LogicalType::BOOLEAN)
        .Add("utf8_validation", LogicalType::VARCHAR)
        .Add("rendering", LogicalType::VARCHAR)
        .Add("format", LogicalType::VARCHAR)
        .Add("compression", LogicalType::VARCHAR)
        .Add("file_compression", LogicalType::VARCHAR);
    });

  table_function.serialize = Serialize;

  table_function.projection_pushdown = true;
  table_function.filter_pushdown = true;
  table_function.filter_prune = true;
}

void JSONScan::AddReadJSONParameters(TableFunction& table_function) {
  // extends the options TableFunctionDefaults declares
  table_function.GetSignature().ExtendTypedKwargs([](TypedKwargs& options) {
    options.Add("columns", LogicalType::ANY)
      .Add("auto_detect", LogicalType::BOOLEAN)
      .Add("geojson", LogicalType::BOOLEAN)
      .Add("sample_size", LogicalType::BIGINT)
      .Add("dateformat", LogicalType::VARCHAR)
      .Add("date_format", LogicalType::VARCHAR)
      .Add("timestampformat", LogicalType::VARCHAR)
      .Add("timestamp_format", LogicalType::VARCHAR)
      .Add("records", LogicalType::ANY)
      .Add("array", LogicalType::BOOLEAN)
      .Add("maximum_sample_files", LogicalType::BIGINT);
  });
}

void JSONScan::AddAutoDetectParameters(TableFunction& table_function) {
  table_function.GetSignature().ExtendTypedKwargs([](TypedKwargs& options) {
    options.Add("maximum_depth", LogicalType::BIGINT)
      .Add("field_appearance_threshold", LogicalType::DOUBLE)
      .Add("convert_strings_to_integers", LogicalType::BOOLEAN)
      .Add("map_inference_threshold", LogicalType::BIGINT);
  });
}

bool JSONScan::ParseOption(ClientContext& context, const Identifier& key,
                           const Value& value, JSONReaderOptions& options) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Cannot use NULL as argument to key ",
                            SQLQuotedIdentifier::ToString(key)));
  }
  if (key == "ignore_errors") {
    options.ignore_errors = BooleanValue::Get(value);
    return true;
  }
  if (key == "strict") {
    options.strict = BooleanValue::Get(value);
    return true;
  }
  if (key == "utf8_validation") {
    options.utf8_validation = ParseUtf8Validation(StringValue::Get(value));
    return true;
  }
  if (key == "rendering") {
    options.rendering =
      ValueRenderingFromString(StringValue::Get(value), "rendering");
    return true;
  }
  if (key == "maximum_object_size") {
    options.maximum_object_size =
      std::max<idx_t>(UIntegerValue::Get(value), options.maximum_object_size);
    return true;
  }
  if (key == "format") {
    auto arg = absl::AsciiStrToLower(StringValue::Get(value));
    static const auto FORMAT_OPTIONS = case_insensitive_map_t<JSONFormat>{
      {"auto", JSONFormat::AUTO_DETECT},
      {"unstructured", JSONFormat::UNSTRUCTURED},
      {"newline_delimited", JSONFormat::NEWLINE_DELIMITED},
      {"nd", JSONFormat::NEWLINE_DELIMITED},
      {"array", JSONFormat::ARRAY}};
    auto lookup = FORMAT_OPTIONS.find(arg);
    if (lookup == FORMAT_OPTIONS.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("format must be one of [",
                absl::StrJoin(FORMAT_OPTIONS, ", ",
                              [](std::string* out, const auto& pair) {
                                absl::StrAppend(out, "'", pair.first, "'");
                              }),
                "], not '", arg, "'"));
    }
    options.format = lookup->second;
    options.format_specified = true;
    return true;
  }
  if (key == "array") {
    // "array" is a shorthand for the format - a JSON array of values, or
    // newline-delimited values
    options.format = BooleanValue::Get(value) ? JSONFormat::ARRAY
                                              : JSONFormat::NEWLINE_DELIMITED;
    options.format_specified = true;
    return true;
  }
  if (key == "columns") {
    ParseColumnsParameter(context, value, "read_json", options.name_list,
                          options.sql_type_list);
    return true;
  }
  if (key == "auto_detect") {
    options.auto_detect = BooleanValue::Get(value);
    options.auto_detect_specified = true;
    return true;
  }
  if (key == "geojson") {
    options.geojson = BooleanValue::Get(value);
    return true;
  }
  if (key == "sample_size") {
    auto arg = BigIntValue::Get(value);
    if (arg == -1) {
      options.sample_size = std::numeric_limits<idx_t>::max();
    } else if (arg > 0) {
      options.sample_size = arg;
    } else {
      // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("read_json \"sample_size\" parameter must be positive, or -1 "
                "to sample all input files entirely, up to "
                "\"maximum_sample_files\" files."));
      // LCOV_EXCL_STOP
    }
    return true;
  }
  if (key == "maximum_depth") {
    auto arg = BigIntValue::Get(value);
    if (arg == -1) {
      options.max_depth = std::numeric_limits<idx_t>::max();
    } else {
      options.max_depth = arg;
    }
    return true;
  }
  if (key == "field_appearance_threshold") {
    auto arg = DoubleValue::Get(value);
    if (arg < 0 || arg > 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("read_json_auto \"field_appearance_threshold\" "
                              "parameter must be between 0 and 1"));
    }
    options.field_appearance_threshold = arg;
    return true;
  }
  if (key == "map_inference_threshold") {
    auto arg = BigIntValue::Get(value);
    if (arg == -1) {
      options.map_inference_threshold = std::numeric_limits<idx_t>::max();
    } else if (arg >= 0) {
      options.map_inference_threshold = arg;
    } else {
      // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "read_json_auto \"map_inference_threshold\" parameter must be 0 or "
          "positive, or -1 to disable map inference for consistent objects."));
      // LCOV_EXCL_STOP
    }
    return true;
  }
  if (key == "dateformat" || key == "date_format") {
    options.date_format =
      ParseDateFormatOption(LogicalTypeId::DATE, StringValue::Get(value));
    if (!options.date_format.empty()) {
      StrpTimeFormat format;
      auto error =
        StrTimeFormat::ParseFormatSpecifier(options.date_format, format);
      if (!error.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
          ERR_MSG("read_json could not parse \"dateformat\": '", error, "'."));
      }
    }
    return true;
  }
  if (key == "timestampformat" || key == "timestamp_format") {
    options.timestamp_format =
      ParseDateFormatOption(LogicalTypeId::TIMESTAMP, StringValue::Get(value));
    if (!options.timestamp_format.empty()) {
      StrpTimeFormat format;
      auto error =
        StrTimeFormat::ParseFormatSpecifier(options.timestamp_format, format);
      if (!error.empty()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
          ERR_MSG("read_json could not parse \"timestampformat\": '", error,
                  "'."));
      }
    }
    return true;
  }
  if (key == "records") {
    // records is tri-state: 'auto', 'true' or 'false'. Accept a boolean for the
    // latter two, since records = false reads more naturally than records =
    // 'false'.
    const std::string_view arg =
      value.type().id() == LogicalTypeId::BOOLEAN
        ? std::string_view{BooleanValue::Get(value) ? "true" : "false"}
        : StringValue::Get(value);
    if (arg == "auto") {
      options.record_type = JSONRecordType::AUTO_DETECT;
    } else if (arg == "true") {
      options.record_type = JSONRecordType::RECORDS;
    } else if (arg == "false") {
      options.record_type = JSONRecordType::VALUES;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("read_json requires \"records\" to be one of "
                              "['auto', 'true', 'false']."));
    }
    return true;
  }
  if (key == "maximum_sample_files") {
    auto arg = BigIntValue::Get(value);
    if (arg == -1) {
      options.maximum_sample_files = std::numeric_limits<idx_t>::max();
    } else if (arg > 0) {
      options.maximum_sample_files = arg;
    } else {
      // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("read_json \"maximum_sample_files\" parameter must be "
                "positive, or -1 to remove the limit on the number of files "
                "used to sample \"sample_size\" rows."));
      // LCOV_EXCL_STOP
    }
    return true;
  }
  if (key == "convert_strings_to_integers") {
    options.convert_strings_to_integers = BooleanValue::Get(value);
    return true;
  }
  return false;
}

void JSONScan::BindSchema(
  ClientContext& context, JSONScanData& json_data, MultiFileList& files,
  std::vector<std::shared_ptr<JsonSource>>& sampled_sources,
  std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
  auto& options = json_data.options;
  names = options.name_list;
  return_types = options.sql_type_list;
  if (options.record_type == JSONRecordType::AUTO_DETECT &&
      return_types.size() > 1) {
    // More than one specified column implies records
    options.record_type = JSONRecordType::RECORDS;
  }

  // Specifying column names overrides auto-detect
  if (!return_types.empty()) {
    options.auto_detect = false;
  }

  if (!options.auto_detect) {
    // Need to specify columns if RECORDS and not auto-detecting
    if (return_types.empty()) {
      // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("When auto_detect=false, read_json requires columns to be "
                "specified through the \"columns\" parameter."));
      // LCOV_EXCL_STOP
    }
    // If we are reading VALUES, we can only have one column
    if (options.record_type == JSONRecordType::VALUES &&
        return_types.size() != 1) {
      // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "read_json requires a single column to be specified through the "
          "\"columns\" parameter when \"records\" is set to 'false'."));
      // LCOV_EXCL_STOP
    }
  }

  // Reading GeoJSON is opt-in, but a .geojson / .geojsonl file name is opt-in
  // enough
  if (!options.geojson.has_value()) {
    const auto format = ParseFileNameExtensions(
                          FileNameForRead(files.GetFirstFile().path, context))
                          .format;
    options.geojson = format == "geojson" || format == "geojsonl";
  }
  // COPY ... FROM hardcodes RECORDS because it takes its columns from the
  // target table. For GeoJSON we still need to know whether those columns live
  // in a Feature's "properties", so let the structure decide.
  if (options.geojson.value() && !options.auto_detect &&
      !options.name_list.empty() &&
      options.record_type == JSONRecordType::RECORDS) {
    options.record_type = JSONRecordType::AUTO_DETECT;
  }

  json_data.InitializeFormats();

  if (options.auto_detect ||
      options.record_type == JSONRecordType::AUTO_DETECT) {
    JSONScan::AutoDetect(context, json_data, files.GetAllFiles(),
                         sampled_sources, return_types, names);
    D_ASSERT(return_types.size() == names.size());
  }
  json_data.SetKeys(names, return_types);
}

void JSONScan::FinalizeBind(JSONScanData& json_data,
                            std::span<Identifier> names) {
  auto& options = json_data.options;
  auto& transform_options = json_data.transform_options;
  transform_options.strict_cast = !options.ignore_errors;
  transform_options.error_duplicate_key = !options.ignore_errors;
  transform_options.error_missing_key = false;
  transform_options.error_unknown_key =
    options.auto_detect && !options.ignore_errors;
  transform_options.date_format_map = json_data.date_format_map.get();
  transform_options.delay_error = true;
  transform_options.rendering = options.rendering;

  if (!options.auto_detect) {
    return;
  }
  // Note that we can't change json_data.key_names, because the JSON reader gets
  // columns by exact name, not position
  DeduplicateColumnNames(names);
}

void JSONScan::DeduplicateColumnNames(std::span<Identifier> names) {
  QueryResult::DeduplicateColumns(names, nullptr, "_");
}

}  // namespace duckdb
