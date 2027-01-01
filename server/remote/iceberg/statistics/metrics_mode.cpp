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

#include "server/remote/iceberg/statistics/metrics_mode.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/metadata/table_metadata.hpp"

namespace duckdb {

IcebergMetricsConfig ParseMetricsMode(std::string_view raw) {
  if (absl::EqualsIgnoreCase(raw, "none")) {
    return {IcebergMetricsMode::NONE, 0};
  }
  if (absl::EqualsIgnoreCase(raw, "counts")) {
    return {IcebergMetricsMode::COUNTS, 0};
  }
  if (absl::EqualsIgnoreCase(raw, "full")) {
    return {IcebergMetricsMode::FULL, DConstants::INVALID_INDEX};
  }
  if (absl::StartsWithIgnoreCase(raw, "truncate(") && raw.ends_with(')')) {
    const auto inner = raw.substr(9, raw.size() - 10);
    uint64_t length = 0;
    if (fast_float::from_chars_advanced(
          inner.data(), inner.data() + inner.size(), length,
          fast_float::parse_options{
            fast_float::chars_format::allow_leading_plus |
            fast_float::chars_format::skip_white_space})
            .ec == std::errc{} &&
        length > 0) {
      return {IcebergMetricsMode::TRUNCATE, length};
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Invalid metrics mode '", raw,
                            "': truncate length must be a positive integer"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("Invalid write.metadata.metrics mode '", raw,
            "': expected 'none', 'counts', 'truncate(<n>)', or 'full'"));
}

IcebergMetricsConfig GetDefaultMetricsConfig(
  const IcebergTableMetadata& table_metadata) {
  auto prop = table_metadata.GetTableProperty("write.metadata.metrics.default");
  if (prop.empty()) {
    // Iceberg's default when unset is truncate(16).
    return IcebergMetricsConfig();
  }
  return ParseMetricsMode(prop);
}

IcebergMetricsConfig GetColumnMetricsConfig(
  const IcebergTableMetadata& table_metadata,
  const IcebergMetricsConfig& default_config, const std::string& column_name) {
  auto prop = table_metadata.GetTableProperty(
    absl::StrCat("write.metadata.metrics.column.", column_name));
  if (prop.empty()) {
    return default_config;
  }
  return ParseMetricsMode(prop);
}

}  // namespace duckdb
