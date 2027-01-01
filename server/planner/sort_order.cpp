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

#include "server/planner/sort_order.hpp"

#include "iresearch/utils/debug/unreachable.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

OrderType ResolveOrder(const ClientContext& context, OrderType order) {
  return order == OrderType::ORDER_DEFAULT
           ? Settings::Get<DefaultOrderSetting>(context)
           : order;
}

OrderByNullType ResolveNullOrder(const ClientContext& context, OrderType order,
                                 OrderByNullType nulls) {
  if (nulls != OrderByNullType::ORDER_DEFAULT) {
    return nulls;
  }
  const bool ascending = order == OrderType::ASCENDING;
  const auto first = [&] {
    switch (Settings::Get<DefaultNullOrderSetting>(context)) {
      case DefaultOrderByNullType::NULLS_FIRST:
        return true;
      case DefaultOrderByNullType::NULLS_LAST:
        return false;
      case DefaultOrderByNullType::NULLS_FIRST_ON_ASC_LAST_ON_DESC:
        return ascending;
      case DefaultOrderByNullType::NULLS_LAST_ON_ASC_FIRST_ON_DESC:
        return !ascending;
      default:
        SDB_UNREACHABLE();
    }
  }();
  return first ? OrderByNullType::NULLS_FIRST : OrderByNullType::NULLS_LAST;
}

}  // namespace duckdb
