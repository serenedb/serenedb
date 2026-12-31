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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/size.hpp"
#include "server/execution/aggregate/packed_bins.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"

namespace irs {

class RowsPerGroup {
 public:
  bool IsKnown() const { return Get() != kUnknown; }
  bool MayLeaveLoneRows(size_t rows) const {
    return rows >= (IsKnown() ? kLeastRows : kLeastSampledRows) &&
           LeavesLoneRows(Get());
  }
  static bool LeavesLoneRows(double rows_per_group) {
    return rows_per_group <= kMostWithLoneRows;
  }

  void Reset() { Set(kUnknown); }
  void Note(size_t rows, size_t groups) {
    if (!IsKnown() && rows >= STANDARD_VECTOR_SIZE && groups != 0) {
      Set(static_cast<double>(rows) / static_cast<double>(groups));
    }
  }
  void NoteFewLoneRows() { Set(std::numeric_limits<double>::infinity()); }

 private:
  static constexpr double kUnknown = 0;
  static constexpr double kMostWithLoneRows = 1.25;
  static constexpr size_t kLeastRows = 4 * STANDARD_VECTOR_SIZE;
  static constexpr size_t kLeastSampledRows = 16 * STANDARD_VECTOR_SIZE;

  double Get() const { return _value.load(std::memory_order_relaxed); }
  void Set(double value) { _value.store(value, std::memory_order_relaxed); }

  std::atomic<double> _value{kUnknown};
};

class LoneRows {
 public:
  LoneRows(duckdb::ClientContext& context,
           const duckdb::TupleDataLayout& layout);

  bool Find(duckdb::TupleDataCollection& rows, RowsPerGroup& known);

  size_t Count() const { return _lone_rows; }
  size_t SharedCount() const { return _rows - _lone_rows; }
  size_t SelectShared(size_t offset, size_t count,
                      duckdb::SelectionVector& shared,
                      duckdb::SelectionVector* lone = nullptr) const;

 private:
  template<typename T>
  std::span<T> Reserve(duckdb::AllocatedData& data, size_t count);
  double SampleRowsPerGroup(duckdb::TupleDataCollection& rows);
  void CountRows(duckdb::TupleDataCollection& rows);

  duckdb::ClientContext& _context;
  const size_t _hash_offset;
  size_t _rows = 0;
  size_t _lone_rows = 0;
  duckdb::AllocatedData _words;
  duckdb::AllocatedData _bins;
  DifferentKeys _sampled_keys;
  duckdb::RandomEngine _random;
};

}  // namespace irs
