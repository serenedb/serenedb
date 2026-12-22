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
#include "server/planner/expression/cast.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/string.hpp"

#include "server/function/search/ts_common.hpp"

namespace sdb::connector {

void FromPrefix(BoolTarget parent, const FilterContext& ctx,
                const SearchColumnInfo& column_info,
                const duckdb::BoundFunctionExpression& func) {
  SDB_ASSERT(func.GetChildren().size() == 1);
  std::string prefix;
  GetVarcharArg(*func.GetChildren()[0], prefix,
                {"ts_starts_with text", "Example: ts_starts_with('pre')."});
  if (column_info.logical_type.id() != duckdb::LogicalTypeId::VARCHAR &&
      column_info.logical_type.id() != duckdb::LogicalTypeId::BLOB) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ts_starts_with field is not VARCHAR"),
                    ERR_HINT("Example: ts_starts_with('pre'). ts_starts_with "
                             "requires a VARCHAR column."));
  }
  auto& filter = AddMaybeNegated<irs::ByPrefix>(parent, ctx, column_info);
  filter.SetBoost(ctx.boost);
  SetField(filter, column_info);
  auto& pf_opts = *filter.mutable_options();
  pf_opts.term.assign(irs::ViewCast<irs::byte_type>(std::string_view{prefix}));
}

}  // namespace sdb::connector
