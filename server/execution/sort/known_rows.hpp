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

#include <cstddef>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/sort/key_boundary.hpp"
#include "server/execution/sort/key_vectors.hpp"
#include "server/execution/sort/keyed_rows.hpp"

namespace irs {

class KnownRows {
 public:
  struct Point {
    std::string key;
    size_t rows;
  };

  KnownRows(size_t limit, duckdb::SortKeyBoundary& boundary)
    : _limit{limit}, _boundary{boundary} {}

  size_t Limit() const { return _limit; }
  duckdb::SortKeyBoundary& Boundary() { return _boundary; }

  void TryAdd(std::vector<Point>& points);
  void Add(std::vector<Point>& points);
  void Reset();

 private:
  void AddLocked(std::vector<Point>& points)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void AddLocked(Point& point) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  const size_t _limit;
  duckdb::SortKeyBoundary& _boundary;
  absl::Mutex _mutex;
  TrackedVector<Point> _points ABSL_GUARDED_BY(_mutex);
  size_t _rows ABSL_GUARDED_BY(_mutex) = 0;
  size_t _unpublished ABSL_GUARDED_BY(_mutex) = 0;
};

class BatchKeys {
 public:
  BatchKeys(const KeyedRows& columns, size_t limit)
    : _columns{columns},
      _limit{limit},
      _keys{columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()} {}

  auto Less() const { return _keys.SortKeys().LessFrom(0); }

  std::span<ordering::WordRow> SelectFirst(const duckdb::DataChunk& rows);
  std::string LastKey(const duckdb::DataChunk& rows);
  void Split(std::span<ordering::WordRow> rows,
             std::span<const size_t> ranks) const;
  std::span<const ordering::WordRow> RowsOfFirstGroups(
    const duckdb::DataChunk& rows);
  double PartUpTo(const duckdb::DataChunk& rows, double quantile_of_others,
                  std::span<const uint8_t> are_asked);
  std::vector<duckdb::sel_t> SortFirst(
    const duckdb::DataChunk& rows, size_t begin,
    ordering::StopCheck check_stop = ordering::kNeverStops);

 private:
  std::span<ordering::WordRow> Load(const duckdb::DataChunk& rows,
                                    size_t begin);
  void HashKeys(const duckdb::DataChunk& rows, duckdb::Vector& hashes) const;

  const KeyedRows& _columns;
  const size_t _limit;
  KeyVectors _keys;
  ordering::SortBuffer<ordering::WordRow> _items;
};

}  // namespace irs
