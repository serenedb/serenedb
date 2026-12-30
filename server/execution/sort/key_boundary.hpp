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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <atomic>
#include <span>

#include "iresearch/utils/sync/published.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"

namespace duckdb {

class SortKeyBoundary {
 public:
  SortKeyBoundary(const LogicalType& first_type,
                  OrderModifiers first_modifiers_p,
                  std::shared_ptr<DynamicFilterData> dynamic_filter_p)
    : dynamic_filter(std::move(dynamic_filter_p)),
      first_modifiers(first_modifiers_p),
      first_value(first_type, 1) {}
  ~SortKeyBoundary();

  const irs::Published<std::string>& Key() const { return key; }
  void Update(string_t new_key);
  void TryUpdate(string_t new_key) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void Reset();

 private:
  bool Tighten(string_t new_key) ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock);
  void UpdateFilter();
  void SetFilter();

  irs::Published<std::string> key;
  absl::Mutex lock;
  std::string tightest ABSL_GUARDED_BY(lock);
  const std::shared_ptr<DynamicFilterData> dynamic_filter;
  const OrderModifiers first_modifiers;
  std::atomic<uint32_t> filter_updates{0};
  irs::Published<std::string>::Reader filter_key;
  Vector first_value;
};

class SortKeyBoundaryFilter {
 public:
  SortKeyBoundaryFilter(Allocator& allocator,
                        std::span<const LogicalType> types,
                        std::vector<OrderModifiers> modifiers);

  void TakeNewest(const SortKeyBoundary& boundary);
  idx_t Select(const SortKeyBoundary& boundary, DataChunk& keys, bool inclusive,
               SelectionVector& sel);
  bool Slice(const SortKeyBoundary& boundary, DataChunk& keys, DataChunk& rows,
             SelectionVector& sel);

 private:
  void TryTakeNewest(const SortKeyBoundary& boundary);
  void DecodeKey();
  void Compare(const Vector& input, idx_t col, Vector& result, idx_t count);
  const int8_t* DictionaryOrders(const Vector& input, idx_t count);
  void GatherOrders(const int8_t* dictionary, const Vector& input, idx_t count);
  void Orders(const Vector& input, idx_t col, idx_t count);

  const std::vector<OrderModifiers> modifiers;
  DataChunk compare_chunk;
  DataChunk boundary_values;
  VectorCache comparison_cache;
  Vector comparison;
  SelectionVector ties;
  irs::Published<std::string>::Reader key;
  std::unique_ptr<Vector> dictionary_orders;
  idx_t dictionary_capacity = 0;
  std::string dictionary_id;
};

}  // namespace duckdb
