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

#include <absl/algorithm/container.h>
#include <absl/strings/str_replace.h>

#include <memory>
#include <optional>
#include <tuple>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/types/type_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/json/path.hpp"
#include "server/formats/json/enums.hpp"
#include "server/formats/values/codecs.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/json/structure.hpp"

namespace duckdb {

struct JSONDateFormat {
  StrpTimeFormat format;
  idx_t group = 0;
  uint32_t bit = 0;
  //! The formats with this order of day, month and year: %Y reads the years
  //! that %y reads, so the same format with %Y shows the order too
  uint32_t shown_by = 0;
  idx_t fitting_leaves = 0;
};

struct DateFormatMap {
 public:
  explicit DateFormatMap(
    type_id_map_t<std::vector<JSONDateFormat>> candidate_formats_p)
    : candidate_formats(std::move(candidate_formats_p)) {}

  bool HasFormats(LogicalTypeId type) const {
    return HasFormats(candidate_formats, type);
  }

  const std::vector<JSONDateFormat>& GetFormats(LogicalTypeId type) const {
    D_ASSERT(candidate_formats.find(type) != candidate_formats.end());
    return candidate_formats.find(type)->second;
  }

  void AddLeaf(LogicalTypeId type, uint32_t fitting_formats) {
    const auto found = candidate_formats.find(type);
    if (found == candidate_formats.end()) {
      return;
    }
    for (auto& candidate : found->second) {
      candidate.fitting_leaves += (fitting_formats & candidate.shown_by) != 0;
    }
  }

  void PreferFittingFormats() {
    for (auto& [type, formats] : candidate_formats) {
      absl::c_sort(formats, [](const auto& a, const auto& b) {
        return std::tie(a.group, a.fitting_leaves, a.bit) <
               std::tie(b.group, b.fitting_leaves, b.bit);
      });
      for (auto& candidate : formats) {
        candidate.fitting_leaves = 0;
      }
    }
  }

 public:
  static void AddFormat(
    type_id_map_t<std::vector<JSONDateFormat>>& candidate_formats,
    LogicalTypeId type, const std::string& format_string, idx_t group = 0) {
    auto& formats = candidate_formats[type];
    const auto bit = uint32_t(1) << formats.size();
    auto& candidate = formats.emplace_back();
    candidate.group = group;
    candidate.bit = bit;
    candidate.shown_by = bit;
    for (const auto& format : formats) {
      if (format_string ==
          absl::StrReplaceAll(format.format.format_specifier, {{"%Y", "%y"}})) {
        candidate.shown_by |= format.bit;
      }
    }
    const auto error =
      StrpTimeFormat::ParseFormatSpecifier(format_string, candidate.format);
    if (!error.empty()) {
      formats.pop_back();
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_DATETIME_FORMAT),
                      ERR_MSG(error));
    }
  }

  static bool HasFormats(
    const type_id_map_t<std::vector<JSONDateFormat>>& candidate_formats,
    LogicalTypeId type) {
    return candidate_formats.find(type) != candidate_formats.end();
  }

  std::shared_ptr<const JSONStructureNode> sampled;

 private:
  type_id_map_t<std::vector<JSONDateFormat>> candidate_formats;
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
