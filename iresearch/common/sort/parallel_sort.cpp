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

#include "iresearch/common/sorting/parallel_sort.hpp"

#include <memory>
#include <utility>

#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"

namespace irs {
namespace {

std::vector<duckdb::BoundOrderByNode> OrdersOf(
  std::span<const duckdb::LogicalType> types,
  std::span<const ParallelSort::Key> keys) {
  std::vector<duckdb::BoundOrderByNode> orders;
  orders.reserve(keys.size());
  for (const auto& [column, modifiers] : keys) {
    orders.emplace_back(modifiers.order_type, modifiers.null_type,
                        std::make_unique<duckdb::BoundReferenceExpression>(
                          types[column], column));
  }
  return orders;
}

}  // namespace

ParallelSort::ParallelSort(duckdb::ClientContext& context,
                           std::span<const duckdb::LogicalType> types,
                           std::vector<Key> keys,
                           std::span<const duckdb::idx_t> output, size_t rows,
                           RowSorter::Reader reader)
  : _context{context},
    _keys{std::move(keys)},
    _columns{OrdersOf(types, _keys), types, output, KeyedRows::Texts::Packed},
    _format{context, _columns},
    _sorter{context, _format, nullptr, rows, reader} {}

}  // namespace irs
