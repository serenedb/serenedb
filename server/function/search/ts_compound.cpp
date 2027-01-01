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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/string.hpp"
#include "server/function/search/ts_common.hpp"
#include "server/planner/expression/cast.hpp"

namespace sdb::connector {

void FromCompound(BoolTarget parent, const FilterContext& ctx,
                  const SearchColumnInfo& column_info,
                  const duckdb::BoundFunctionExpression& func) {
  static constexpr std::string_view kSyntaxHint =
    "Example: ts_compound([ts_phrase('a')], [], ['b','c'], 1). "
    "Buckets are TSQUERY[] or NULL; min_should_match defaults to 1.";
  SDB_ASSERT(func.GetChildren().size() >= 3 && func.GetChildren().size() <= 4);

  std::vector<std::unique_ptr<duckdb::Expression>> synthesised;
  const auto bucket = [&](const duckdb::Expression& arg,
                          std::string_view label) {
    std::vector<const duckdb::Expression*> clauses;
    // NULL bucket-arg -> empty bucket regardless of declared type.
    if (const auto* val = TryGetConstant(arg); val && val->IsNull()) {
      return clauses;
    }
    const auto type_id = arg.GetReturnType().id();
    if (type_id == duckdb::LogicalTypeId::LIST ||
        type_id == duckdb::LogicalTypeId::ARRAY) {
      AppendListItems(arg,
                      {label,
                       "Pass a literal list/array, e.g. ['a', 'b'], or NULL "
                       "for an empty bucket."},
                      clauses, synthesised);
    } else {
      clauses.push_back(&arg);
    }
    return clauses;
  };
  const auto must = bucket(*func.GetChildren()[0], "ts_compound must list arg");
  const auto must_not =
    bucket(*func.GetChildren()[1], "ts_compound must_not list arg");
  const auto should =
    bucket(*func.GetChildren()[2], "ts_compound should list arg");

  if (must.empty() && must_not.empty() && should.empty()) {
    AddMaybeNegated<irs::Empty>(parent, ctx, column_info);
    return;
  }

  // The three buckets of ts_compound are the three buckets of the node, so
  // this is one node rather than a conjunction with a union inside it.
  const auto required =
    AddGroup(MaybeNegated(parent, ctx, column_info), irs::Occur::Must);
  auto& node = *required.node;
  node.SetBoost(ctx.boost);

  auto inner_ctx = ctx;
  inner_ctx.negated = false;
  inner_ctx.boost = irs::kNoBoost;

  for (const auto* clause : must) {
    BuildTSQuery(required, inner_ctx, column_info, *clause);
  }
  if (!must_not.empty()) {
    auto neg_ctx = inner_ctx;
    neg_ctx.negated = true;
    for (const auto* clause : must_not) {
      BuildTSQuery(required, neg_ctx, column_info, *clause);
    }
  }
  if (!should.empty()) {
    int64_t min_should = 1;
    if (func.GetChildren().size() == 4) {
      GetIntArg(*func.GetChildren()[3], min_should,
                {"ts_compound min_should_match", kSyntaxHint});
      if (min_should < 1 || min_should > static_cast<int64_t>(should.size())) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ts_compound min_should_match must be in [1, ",
                                should.size(), "], got ", min_should),
                        ERR_HINT(kSyntaxHint));
      }
    }
    const BoolTarget optional{&node, irs::Occur::Should};
    for (const auto* clause : should) {
      BuildTSQuery(optional, inner_ctx, column_info, *clause);
    }
    SetMinMatch(node, static_cast<size_t>(min_should));
  } else if (func.GetChildren().size() == 4) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "ts_compound min_should_match makes no sense without should clauses"),
      ERR_HINT(kSyntaxHint));
  }
}

}  // namespace sdb::connector
