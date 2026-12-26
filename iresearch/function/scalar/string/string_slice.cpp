////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/match.h>

#include "iresearch/common/string_util.hpp"
#include "iresearch/function/scalar/string_common.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/string_stats.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {
namespace {

// Find the byte length of the first character_count UTF-8 code points.
bool GetPrefixByteLength(std::string_view value, idx_t character_count,
                         idx_t& byte_count) {
  byte_count = 0;
  for (idx_t character_idx = 0; character_idx < character_count;
       character_idx++) {
    if (byte_count >= value.size()) {
      return false;
    }
    uint32_t codepoint;
    const auto codepoint_size = irs::utf8_utils::DecodeWellFormed(
      value.data() + byte_count, value.size() - byte_count, codepoint);
    if (codepoint_size == 0) {
      return false;
    }
    byte_count += codepoint_size;
  }
  return true;
}

// Return at most character_count UTF-8 code points, preserving shorter values
// in full.
bool GetPrefix(std::string_view value, idx_t character_count,
               std::string& result) {
  idx_t prefix_size;
  if (!GetPrefixByteLength(value, character_count, prefix_size) &&
      prefix_size != value.size()) {
    return false;
  }
  result = value.substr(0, prefix_size);
  return true;
}

bool GetStringSliceStatsBound(std::string_view value, idx_t prefix_size,
                              optional_idx character_count,
                              std::string& result) {
  auto suffix = value.substr(prefix_size);
  if (!character_count.IsValid()) {
    result = suffix;
    return true;
  }
  return GetPrefix(suffix, character_count.GetIndex(), result);
}

}  // namespace

std::unique_ptr<BaseStatistics> PropagateStringSliceStats(
  FunctionStatisticsInput& input, idx_t start_character_index,
  optional_idx character_count) {
  auto& string_stats = input.child_stats[0];
  if (!StringStats::HasMinMax(string_stats)) {
    return nullptr;
  }

  auto min = StringStats::Min(string_stats);
  auto max = StringStats::Max(string_stats);
  idx_t prefix_size = 0;
  if (!GetPrefixByteLength(min, start_character_index, prefix_size) ||
      prefix_size > absl::FindLongestCommonPrefix(min, max).size()) {
    return nullptr;
  }

  std::string result_min;
  std::string result_max;
  if (!GetStringSliceStatsBound(min, prefix_size, character_count,
                                result_min) ||
      !GetStringSliceStatsBound(max, prefix_size, character_count,
                                result_max)) {
    return nullptr;
  }

  auto result = StringStats::CreateUnknown(input.expr.GetReturnType());
  StringStats::SetMin(result, string_t(result_min),
                      StringStats::GetMinType(string_stats));
  StringStats::SetMax(result, string_t(result_max),
                      StringStats::GetMaxType(string_stats));
  result.CopyValidity(string_stats);
  return result.ToUnique();
}

}  // namespace duckdb
