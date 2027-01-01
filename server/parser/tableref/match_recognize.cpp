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

#include "server/parser/tableref/match_recognize.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/keyword_helper.hpp"

namespace duckdb {

std::string MatchRecognizeRef::ToString() const {
  StackDepth::Check();
  const auto rows_per_match = [&] -> std::string_view {
    switch (config->rows_per_match) {
      case MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ONE:
        return "ONE ROW PER MATCH ";
      case MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ALL:
        return "ALL ROWS PER MATCH ";
      case MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ALL_OMIT_EMPTY:
        return "ALL ROWS PER MATCH OMIT EMPTY MATCHES ";
      case MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ALL_UNMATCHED:
        return "ALL ROWS PER MATCH WITH UNMATCHED ROWS ";
      default:
        return {};
    }
  }();
  const auto after_match = [&] -> std::string_view {
    switch (config->after_match) {
      case MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_NEXT_ROW:
        return "AFTER MATCH SKIP TO NEXT ROW ";
      case MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_LAST_ROW:
        return "AFTER MATCH SKIP PAST LAST ROW ";
      case MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_FIRST_VAR:
        return "AFTER MATCH SKIP TO FIRST ";
      case MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_LAST_VAR:
        return "AFTER MATCH SKIP TO LAST ";
      default:
        return {};
    }
  }();
  const bool skip_to_variable =
    config->after_match ==
      MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_FIRST_VAR ||
    config->after_match ==
      MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_LAST_VAR;
  const auto measure_formatter =
    [](std::string* out, const std::unique_ptr<ParsedExpression>& measure) {
      absl::StrAppend(out, measure->ToString(), " AS ",
                      SQLIdentifier::ToString(measure->GetAlias()));
    };
  const auto subset_formatter = [](std::string* out,
                                   const MatchRecognizeSubset& subset) {
    absl::StrAppend(
      out, SQLIdentifier::ToString(subset.name), " = (",
      absl::StrJoin(subset.members, ", ", SQLIdentifierFormatter()), ")");
  };
  const auto define_formatter =
    [](std::string* out, const std::unique_ptr<ParsedExpression>& define) {
      absl::StrAppend(out, SQLIdentifier::ToString(define->GetAlias()), " AS ",
                      define->ToString());
    };
  const bool has_partitions = !config->partition_expressions.empty();
  const bool has_orders = !config->order_by_expressions.empty();
  const bool has_measures = !config->measures_expression_list.empty();
  const bool has_defines =
    !config->define_auto && !config->defines_expression_list.empty();
  return BaseToString(
    absl::StrCat(
      input->ToString(), " MATCH_RECOGNIZE(",
      has_partitions ? "PARTITION BY " : "",
      absl::StrJoin(config->partition_expressions, ", ", ToStringFormatter()),
      has_partitions ? " " : "", has_orders ? "ORDER BY " : "",
      absl::StrJoin(config->order_by_expressions, ", ", ToStringFormatter()),
      has_orders ? " " : "", has_measures ? "MEASURES " : "",
      absl::StrJoin(config->measures_expression_list, ", ", measure_formatter),
      has_measures ? " " : "", rows_per_match, after_match,
      skip_to_variable ? SQLIdentifier::ToString(config->after_match_variable)
                       : std::string(),
      skip_to_variable ? " " : "", "PATTERN (", config->pattern->ToString(),
      ")", config->subsets.empty() ? "" : " SUBSET ",
      absl::StrJoin(config->subsets, ", ", subset_formatter),
      config->define_auto ? " DEFINE AUTO"
      : has_defines       ? " DEFINE "
                          : "",
      has_defines
        ? absl::StrJoin(config->defines_expression_list, ", ", define_formatter)
        : std::string(),
      ")"),
    column_name_alias);
}

}  // namespace duckdb
