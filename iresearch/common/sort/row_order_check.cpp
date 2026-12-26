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

#include "iresearch/common/sorting/row_order_check.hpp"

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

template<typename OP>
idx_t RowOrderCheck::Compare(const Vector& values, OP&& compare) {
  Vector prev(values, 0, pairs);
  Vector curr(values, 1, pairs + 1);
  if (all) {
    return compare(prev, curr, nullptr);
  }
  prev.Slice(peers, count);
  curr.Slice(peers, count);
  return compare(prev, curr, &peers);
}

idx_t RowOrderCheck::KeepPeers(const Vector& values) {
  if (count) {
    count = Compare(values, [&](const Vector& prev, const Vector& curr,
                                optional_ptr<const SelectionVector> sel) {
      return VectorOperations::NotDistinctFrom(prev, curr, sel, count, &matches,
                                               nullptr);
    });
    std::swap(peers, matches);
    all = false;
  }
  return count;
}

idx_t RowOrderCheck::CountBreaks(const std::vector<BoundOrderByNode>& orders,
                                 const std::vector<column_t>& order_ids,
                                 const idx_t first_order,
                                 const DataChunk& rows) {
  idx_t breaks = 0;
  for (auto i = first_order; i < orders.size() && count; ++i) {
    const auto& values = rows.data[order_ids[i]];
    const auto ascending = orders[i].type == OrderType::ASCENDING;
    const auto nulls_are_largest =
      ascending == (orders[i].null_order == OrderByNullType::NULLS_LAST);
    if (!nulls_are_largest && values.Validity().CanHaveNull()) {
      if (values.GetVectorType() == VectorType::FLAT_VECTOR &&
          FlatVector::Validity(values).CheckAllInvalid(rows.size())) {
        continue;
      }
      return rows.size();
    }
    const auto found =
      Compare(values, [&](const Vector& prev, const Vector& curr,
                          optional_ptr<const SelectionVector> sel) {
        return ascending ? VectorOperations::DistinctGreaterThan(
                             prev, curr, sel, count, &matches, nullptr)
                         : VectorOperations::DistinctLessThan(
                             prev, curr, sel, count, &matches, nullptr);
      });
    if (found) {
      break_begin = matches.get_index(0) + 1;
      breaks += found;
    }
    if (i + 1 < orders.size() && breaks <= 1) {
      KeepPeers(values);
    }
  }
  return breaks;
}

}  // namespace duckdb
