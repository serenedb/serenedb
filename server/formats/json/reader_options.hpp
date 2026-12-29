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

#pragma once

#include <optional>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/types/type_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/json/path.hpp"
#include "server/formats/json/enums.hpp"
#include "server/formats/values/codecs.hpp"
#include "server/function/scalar/date/strftime_format.hpp"

namespace duckdb {

struct DateFormatMap {
  friend class MutableDateFormatMap;

 public:
  explicit DateFormatMap(
    type_id_map_t<std::vector<StrpTimeFormat>> candidate_formats_p)
    : candidate_formats(std::move(candidate_formats_p)) {}

  bool HasFormats(LogicalTypeId type) const {
    return HasFormats(candidate_formats, type);
  }

  const StrpTimeFormat& GetFormat(LogicalTypeId type) const {
    D_ASSERT(candidate_formats.find(type) != candidate_formats.end());
    return candidate_formats.find(type)->second.back();
  }

  const std::vector<StrpTimeFormat>& GetFormats(LogicalTypeId type) const {
    D_ASSERT(candidate_formats.find(type) != candidate_formats.end());
    return candidate_formats.find(type)->second;
  }

 public:
  static void AddFormat(
    type_id_map_t<std::vector<StrpTimeFormat>>& candidate_formats,
    LogicalTypeId type, const std::string& format_string) {
    auto& formats = candidate_formats[type];
    formats.emplace_back();
    formats.back().format_specifier = format_string;
    const auto error = StrpTimeFormat::ParseFormatSpecifier(
      formats.back().format_specifier, formats.back());
    if (!error.empty()) {
      formats.pop_back();
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(error));
    }
  }

  static bool HasFormats(
    const type_id_map_t<std::vector<StrpTimeFormat>>& candidate_formats,
    LogicalTypeId type) {
    return candidate_formats.find(type) != candidate_formats.end();
  }

 private:
  type_id_map_t<std::vector<StrpTimeFormat>> candidate_formats;
};

class MutableDateFormatMap {
 public:
  explicit MutableDateFormatMap(DateFormatMap& date_format_map)
    : date_format_map(date_format_map) {}

  bool HasFormats(LogicalTypeId type) {
    absl::MutexLock lock(format_lock);
    return date_format_map.HasFormats(type);
  }

  idx_t NumberOfFormats(LogicalTypeId type) {
    absl::MutexLock lock(format_lock);
    return date_format_map.candidate_formats.at(type).size();
  }

  bool GetFormatAtIndex(LogicalTypeId type, idx_t index,
                        StrpTimeFormat& format) {
    absl::MutexLock lock(format_lock);
    auto& formats = date_format_map.candidate_formats.at(type);
    if (index >= formats.size()) {
      return false;
    }
    format = formats[index];
    return true;
  }

 private:
  absl::Mutex format_lock;
  DateFormatMap& date_format_map;
};

struct JSONReaderOptions {
  //! Scan type
  JSONScanType type = JSONScanType::READ_JSON;
  //! The format of the JSON
  JSONFormat format = JSONFormat::AUTO_DETECT;
  //! Whether record types in the JSON
  JSONRecordType record_type = JSONRecordType::AUTO_DETECT;
  //! Whether or not we should ignore malformed JSON (default to NULL)
  bool ignore_errors = false;
  bool strict = false;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
  ValueRendering rendering = ValueRendering::NATIVE;
  //! Whether file is compressed or not, and if so which compression type
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;
  //! Maximum JSON object size (defaults to 16MB minimum)
  idx_t maximum_object_size = 16777216;
  //! Sample size for detecting schema
  idx_t sample_size = idx_t(STANDARD_VECTOR_SIZE) * 10;
  //! Max depth we go to detect nested JSON schema (defaults to unlimited)
  idx_t max_depth = std::numeric_limits<idx_t>::max();
  //! We divide the number of appearances of each JSON field by the
  //! auto-detection sample size If the average over the fields of an object is
  //! less than this threshold, we default to the MAP type with value type of
  //! merged field types
  double field_appearance_threshold = 0.1;
  //! The maximum number of files we sample to sample sample_size rows
  idx_t maximum_sample_files = 32;
  //! Whether we auto-detect and convert JSON strings to integers
  bool convert_strings_to_integers = false;
  //! Whether we auto-detect a schema
  bool auto_detect = false;
  //! Whether "format" was explicitly specified
  bool format_specified = false;
  //! Whether "auto_detect" was explicitly specified
  bool auto_detect_specified = false;
  //! Whether GeoJSON geometry fragments are inferred as the GEOMETRY type, and
  //! Features are unnested into geometry + property columns. Unset means
  //! "decide from the file name" (.geojson / .geojsonl)
  std::optional<bool> geojson;
  //! If a struct contains more fields than this threshold with at least 80%
  //! similar types, we infer it as MAP type
  idx_t map_inference_threshold = 200;
  //! User-provided list of names (in order)
  std::vector<Identifier> name_list;
  //! User-provided list of types (in order)
  std::vector<LogicalType> sql_type_list;
  //! Forced date/timestamp formats
  std::string date_format;
  std::string timestamp_format;
};

}  // namespace duckdb
