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

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/search/filters/wildcard.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/string.hpp"
#include "server/function/scalar/string/pg_string.hpp"
#include "server/function/search/ngram_pattern.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/planner/expression/cast.hpp"

namespace sdb::connector {

void CheckLikePattern(std::string_view pattern) {
  if (LikePatternEndsWithEscape(pattern)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
                    ERR_MSG("LIKE pattern must not end with escape character"));
  }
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

  if (AddNGramPattern(parent, ctx, column_info, bytes,
                      std::string_view{pattern})) {
    return;
  }
  MaybeNegated(parent, ctx, column_info)
    .Add(irs::CreateByWildcard(
      column_info.field_id, TextOf(column_info),
      irs::ViewCast<irs::byte_type>(std::string_view{pattern}), ctx.boost,
      bytes));
}

}  // namespace sdb::connector
