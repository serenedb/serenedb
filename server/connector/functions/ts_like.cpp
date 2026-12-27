////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/wildcard_tokenizer.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/search/filters/wildcard_filter.hpp>
#include <iresearch/search/filters/wildcard_ngram_filter.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/string.hpp>

#include "connector/json_filter_builder.hpp"
#include "string.hpp"
#include "ts_common.hpp"

namespace sdb::connector {

void CheckLikePattern(std::string_view pattern) {
  if (LikePatternEndsWithEscape(pattern)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
                    ERR_MSG("LIKE pattern must not end with escape character"));
  }
}

bool AddWildcardNGram(BoolTarget parent, const FilterContext& ctx,
                      const SearchColumnInfo& column_info,
                      std::string_view function, std::string_view pattern,
                      std::optional<irs::RegexpSyntax> syntax, bool bytes) {
  auto& analyzer = *column_info.tokenizer.analyzer;
  if (analyzer.type() != irs::Type<irs::analysis::WildcardTokenizer>::id()) {
    return false;
  }
  if (!column_info.path.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(function, " is not supported on ", JsonPlaceOf(column_info),
              " with a wildcard dictionary"),
      ERR_HINT("Index the path as an expression, as in "
               "USING inverted ((doc -> 'key') dict)."));
  }
  auto& tokenizer =
    irs::utils::downCast<irs::analysis::WildcardTokenizer>(analyzer);
  const bool has_positions =
    irs::IsSubsetOf(irs::IndexFeatures::Pos, column_info.tokenizer.features);
  auto& filter =
    AddMaybeNegated<irs::ByWildcardNGram>(parent, ctx, column_info);
  filter.SetBoost(ctx.boost);
  filter.SetScorer(&irs::ForceConstScore());
  SetField(filter, column_info);
  auto& options = *filter.mutable_options();
  options =
    syntax
      ? irs::ByWildcardNGramOptions{irs::ViewCast<irs::byte_type>(pattern),
                                    *syntax, tokenizer, has_positions, bytes}
      : irs::ByWildcardNGramOptions{pattern, tokenizer, has_positions, bytes};
  SDB_ASSERT(irs::field_limits::valid(column_info.tokenizer.tokenizer_column));
  options.store_field_id = column_info.tokenizer.tokenizer_column;
  return true;
}

void FromLike(BoolTarget parent, const FilterContext& ctx,
              const SearchColumnInfo& column_info,
              const duckdb::BoundFunctionExpression& func) {
  SDB_ASSERT(func.GetChildren().size() == 1);

  std::string pattern;
  GetVarcharArg(*func.GetChildren()[0], pattern,
                {"ts_like pattern", "Example: ts_like('foo%bar')."});
  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_like field is not VARCHAR"),
      ERR_HINT("ts_like requires a VARCHAR column with identity or wildcard "
               "analyzer."));
  }
  CheckLikePattern(pattern);
  const bool bytes = ComparesBytes(column_info, func);

  if (AddWildcardNGram(parent, ctx, column_info, "ts_like", pattern,
                       std::nullopt, bytes)) {
    return;
  }
  MaybeNegated(parent, ctx, column_info)
    .Add(irs::CreateByWildcard(
      FieldOf(column_info), TextOf(column_info),
      irs::ViewCast<irs::byte_type>(std::string_view{pattern}), ctx.boost,
      bytes));
}

}  // namespace sdb::connector
