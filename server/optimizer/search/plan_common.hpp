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

#pragma once

#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <optional>
#include <utility>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/optimizer/search/filter_builder.hpp"
#include "server/optimizer/search/plan_index.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/storage/index_form.hpp"

namespace sdb::optimizer {

bool StoredColumn(const duckdb::LogicalGet& get,
                  const connector::ScanBindData& bind_data,
                  const duckdb::ColumnBinding& binding);

std::optional<duckdb::TableIndex> SingleReferencedTableIndex(
  const duckdb::Expression& expr);

bool TryClaimIResearchConjunct(
  irs::BooleanFilter& root, const std::unique_ptr<duckdb::Expression>& conjunct,
  const connector::ColumnGetter& getter,
  const connector::ExpressionGetter& expr_getter,
  duckdb::ClientContext& context, connector::FilterScorers* scorers = nullptr);

inline connector::SearchColumnInfo MakeSearchColumnInfo(
  irs::field_id field, const search::FormField* info, duckdb::LogicalType type,
  search::ColumnTokenizer tokenizer) {
  const bool json_leaves = info && info->HasJsonLeafFields();
  return {
    .field_id = field,
    .nullable = info != nullptr,
    .layout = connector::term_dict::LayoutOf(type, json_leaves),
    .logical_type = std::move(type),
    .tokenizer = std::move(tokenizer),
  };
}

using BindingColumnId = absl::AnyInvocable<connector::ColumnId(
  const duckdb::BoundColumnRefExpression&) const>;

struct SearchGetters {
  const connector::ColumnGetter& getter;
  const connector::ExpressionGetter& expr_getter;
  irs::containers::FlatHashSet<irs::field_id>& analyzed_fields;
  const BindingColumnId& column_id;
};

bool WithSearchGetters(PlannedScan& scan, duckdb::ClientContext& context,
                       absl::FunctionRef<bool(const SearchGetters&)> fn);

}  // namespace sdb::optimizer
