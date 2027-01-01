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
#include <limits>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/io/files/file_list.hpp"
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

enum class JsonOptionId : uint8_t {
  MAXIMUM_OBJECT_SIZE,
  IGNORE_ERRORS,
  STRICT_MODE,
  UTF8_VALIDATION,
  RENDERING,
  FORMAT,
  COMPRESSION,
  COLUMNS,
  AUTO_DETECT,
  GEOJSON,
  SAMPLE_SIZE,
  DATE_FORMAT,
  TIMESTAMP_FORMAT,
  RECORDS,
  ARRAY,
  MAXIMUM_SAMPLE_FILES,
  MAXIMUM_DEPTH,
  FIELD_APPEARANCE_THRESHOLD,
  CONVERT_STRINGS_TO_INTEGERS,
  MAP_INFERENCE_THRESHOLD,
};

struct JsonOption {
  std::string_view name;
  JsonOptionId id;
  LogicalTypeId type;
  bool objects = false;
};

std::span<const JsonOption> JsonOptions() {
  using enum JsonOptionId;
  static constexpr JsonOption OPTIONS[] = {
    {"maximum_object_size", MAXIMUM_OBJECT_SIZE, LogicalTypeId::UINTEGER, true},
    {"ignore_errors", IGNORE_ERRORS, LogicalTypeId::BOOLEAN, true},
    {"strict", STRICT_MODE, LogicalTypeId::BOOLEAN, true},
    {"utf8_validation", UTF8_VALIDATION, LogicalTypeId::VARCHAR, true},
    {"rendering", RENDERING, LogicalTypeId::VARCHAR, true},
    {"format", FORMAT, LogicalTypeId::VARCHAR, true},
    {"compression", COMPRESSION, LogicalTypeId::VARCHAR, true},
    {"columns", COLUMNS, LogicalTypeId::ANY},
    {"auto_detect", AUTO_DETECT, LogicalTypeId::BOOLEAN},
    {"geojson", GEOJSON, LogicalTypeId::BOOLEAN},
    {"sample_size", SAMPLE_SIZE, LogicalTypeId::BIGINT},
    {"dateformat", DATE_FORMAT, LogicalTypeId::VARCHAR},
    {"date_format", DATE_FORMAT, LogicalTypeId::VARCHAR},
    {"timestampformat", TIMESTAMP_FORMAT, LogicalTypeId::VARCHAR},
    {"timestamp_format", TIMESTAMP_FORMAT, LogicalTypeId::VARCHAR},
    {"records", RECORDS, LogicalTypeId::ANY},
    {"array", ARRAY, LogicalTypeId::BOOLEAN},
    {"maximum_sample_files", MAXIMUM_SAMPLE_FILES, LogicalTypeId::BIGINT},
    {"maximum_depth", MAXIMUM_DEPTH, LogicalTypeId::BIGINT},
    {"field_appearance_threshold", FIELD_APPEARANCE_THRESHOLD,
     LogicalTypeId::DOUBLE},
    {"convert_strings_to_integers", CONVERT_STRINGS_TO_INTEGERS,
     LogicalTypeId::BOOLEAN},
    {"map_inference_threshold", MAP_INFERENCE_THRESHOLD, LogicalTypeId::BIGINT},
  };
  return OPTIONS;
}

idx_t LimitOption(const Value& value, int64_t least, std::string_view refusal) {
  const auto limit = BigIntValue::Get(value);
  if (limit == -1) {
    return std::numeric_limits<idx_t>::max();
  }
  if (limit < least) {
    // LCOV_EXCL_START
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(refusal));
    // LCOV_EXCL_STOP
  }
  return static_cast<idx_t>(limit);
}

std::string TimeFormatOption(LogicalTypeId type, const Value& value,
                             std::string_view name) {
  auto text = ParseDateFormatOption(type, StringValue::Get(value));
  if (!text.empty()) {
    StrpTimeFormat format;
    const auto error = StrTimeFormat::ParseFormatSpecifier(text, format);
    if (!error.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
        ERR_MSG("read_json could not parse \"", name, "\": '", error, "'."));
    }
  }
  return text;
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

void JSONScan::TableFunctionDefaults(TableFunction& table_function,
                                     JSONScanType type) {
  // read_json_objects always emits a single JSON column - it has no schema
  // options
  const bool objects = type == JSONScanType::READ_JSON_OBJECTS;
  table_function.GetSignature().WithTypedKwargs(
    "options", [&](TypedKwargs& options) {
      for (const auto& option : JsonOptions()) {
        if (!objects || option.objects) {
          options.Add(option.name, option.type);
        }
      }
    });

  table_function.serialize = Serialize;

  table_function.projection_pushdown = true;
  table_function.filter_pushdown = true;
  table_function.filter_prune = true;
}

bool JSONScan::ParseOption(ClientContext& context, const Identifier& key,
                           const Value& value, JSONReaderOptions& options) {
  if (value.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Cannot use NULL as argument to key ",
                            SQLQuotedIdentifier::ToString(key)));
  }
  const auto known = JsonOptions();
  const auto option = absl::c_find_if(
    known, [&](const JsonOption& each) { return key == each.name; });
  if (option == known.end()) {
    return false;
  }
  using enum JsonOptionId;
  switch (option->id) {
    case MAXIMUM_OBJECT_SIZE:
      options.maximum_object_size =
        std::max<idx_t>(UIntegerValue::Get(value), options.maximum_object_size);
      break;
    case IGNORE_ERRORS:
      options.ignore_errors = BooleanValue::Get(value);
      break;
    case STRICT_MODE:
      options.strict = BooleanValue::Get(value);
      break;
    case UTF8_VALIDATION:
      options.utf8_validation = ParseUtf8Validation(StringValue::Get(value));
      break;
    case RENDERING:
      options.rendering =
        ValueRenderingFromString(StringValue::Get(value), "rendering");
      break;
    case FORMAT: {
      struct Format {
        std::string_view name;
        JSONFormat format;
      };
      static constexpr Format FORMATS[] = {
        {"auto", JSONFormat::AUTO_DETECT},
        {"unstructured", JSONFormat::UNSTRUCTURED},
        {"newline_delimited", JSONFormat::NEWLINE_DELIMITED},
        {"nd", JSONFormat::NEWLINE_DELIMITED},
        {"array", JSONFormat::ARRAY},
      };
      const auto arg = absl::AsciiStrToLower(StringValue::Get(value));
      const auto found = absl::c_find_if(
        FORMATS, [&](const Format& known) { return known.name == arg; });
      if (found == std::end(FORMATS)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("format must be one of [",
                  absl::StrJoin(FORMATS, ", ",
                                [](std::string* out, const Format& known) {
                                  absl::StrAppend(out, "'", known.name, "'");
                                }),
                  "], not '", arg, "'"));
      }
      options.format = found->format;
      options.format_specified = true;
      break;
    }
    case COMPRESSION:
      options.compression = FileCompressionType(StringValue::Get(value));
      break;
    case COLUMNS:
      ParseColumnsParameter(context, value, "read_json", options.name_list,
                            options.sql_type_list);
      break;
    case AUTO_DETECT:
      options.auto_detect = BooleanValue::Get(value);
      options.auto_detect_specified = true;
      break;
    case GEOJSON:
      options.geojson = BooleanValue::Get(value);
      break;
    case SAMPLE_SIZE:
      options.sample_size =
        LimitOption(value, 1,
                    "read_json \"sample_size\" parameter must be positive, or "
                    "-1 to sample all input files entirely, up to "
                    "\"maximum_sample_files\" files.");
      break;
    case DATE_FORMAT:
      options.date_format =
        TimeFormatOption(LogicalTypeId::DATE, value, "dateformat");
      break;
    case TIMESTAMP_FORMAT:
      options.timestamp_format =
        TimeFormatOption(LogicalTypeId::TIMESTAMP, value, "timestampformat");
      break;
    case RECORDS: {
      // records is tri-state: 'auto', 'true' or 'false'. Accept a boolean for
      // the latter two, since records = false reads more naturally than records
      // = 'false'.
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
      break;
    }
    case ARRAY:
      // "array" is a shorthand for the format - a JSON array of values, or
      // newline-delimited values
      options.format = BooleanValue::Get(value) ? JSONFormat::ARRAY
                                                : JSONFormat::NEWLINE_DELIMITED;
      options.format_specified = true;
      break;
    case MAXIMUM_SAMPLE_FILES:
      options.maximum_sample_files =
        LimitOption(value, 1,
                    "read_json \"maximum_sample_files\" parameter must be "
                    "positive, or -1 to remove the limit on the number of "
                    "files used to sample \"sample_size\" rows.");
      break;
    case MAXIMUM_DEPTH:
      options.max_depth = static_cast<idx_t>(BigIntValue::Get(value));
      break;
    case FIELD_APPEARANCE_THRESHOLD: {
      auto arg = DoubleValue::Get(value);
      if (arg < 0 || arg > 1) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("read_json_auto \"field_appearance_threshold\" "
                                "parameter must be between 0 and 1"));
      }
      options.field_appearance_threshold = arg;
      break;
    }
    case CONVERT_STRINGS_TO_INTEGERS:
      options.convert_strings_to_integers = BooleanValue::Get(value);
      break;
    case MAP_INFERENCE_THRESHOLD:
      options.map_inference_threshold =
        LimitOption(value, 0,
                    "read_json_auto \"map_inference_threshold\" parameter must "
                    "be 0 or positive, or -1 to disable map inference for "
                    "consistent objects.");
      break;
  }
  return true;
}

void JSONScan::BindSchema(
  ClientContext& context, JSONScanData& json_data, MultiFileList& files,
  irs::TrackedVector<std::shared_ptr<JsonSource>>& sampled_sources,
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
  if (!options.geojson) {
    const auto first_file = files.GetFirstFile().path;
    options.geojson = absl::EndsWithIgnoreCase(first_file, ".geojson") ||
                      absl::EndsWithIgnoreCase(first_file, ".geojsonl");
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
