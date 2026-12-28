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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder.hpp"

namespace duckdb {

Identifier Binder::AliasOrUnnamed(const TableRef& ref) {
  if (!ref.alias.empty()) {
    return ref.alias;
  }
  const auto index = unnamed_subquery_index++;
  return index > 1 ? Identifier{absl::StrCat("unnamed_subquery", index)}
                   : Identifier{"unnamed_subquery"};
}

BoundStatement Binder::Bind(SubqueryRef& ref) {
  const auto binder = CreateBinder(context, this);
  binder->SetInsideSubquery();
  auto subquery = [&] {
    const auto search_siblings_last = [&](bool last) {
      if (!ref.lateral) {
        for (auto i = from_level; i < active_binders.size(); ++i) {
          active_binders[i].get().searched_last = last;
        }
      }
    };
    search_siblings_last(true);
    const absl::Cleanup restore = [&] { search_siblings_last(false); };
    return binder->BindNode(*ref.subquery->node);
  }();
  binder->alias = ref.alias.empty() ? "unnamed_subquery" : ref.alias;
  binder->is_outside_flattened = is_outside_flattened;
  bind_context.AddSubquery(subquery.plan->GetRootIndex(), AliasOrUnnamed(ref),
                           ref.column_name_alias, subquery);
  MoveCorrelatedExpressions(*binder);
  return subquery;
}

}  // namespace duckdb
