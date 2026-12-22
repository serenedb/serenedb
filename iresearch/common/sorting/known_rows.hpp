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

#include <algorithm>
#include <cstddef>
#include <span>
#include <string>
#include <vector>

#include "iresearch/common/sorting/key_vectors.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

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

  void Add(std::vector<Point>& points) ABSL_NO_THREAD_SAFETY_ANALYSIS;
  void Reset();

 private:
  void Take(std::vector<Point>& points) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void Tighten() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void JoinPoints() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  const size_t _limit;
  duckdb::SortKeyBoundary& _boundary;
  absl::Mutex _mutex;
  std::vector<Point> _points ABSL_GUARDED_BY(_mutex);
  size_t _sorted ABSL_GUARDED_BY(_mutex) = 0;
  size_t _rows ABSL_GUARDED_BY(_mutex) = 0;
  std::string _bound ABSL_GUARDED_BY(_mutex);
};

struct SortedBatch {
  struct Quantile {
    std::string key;
    size_t row;
  };

  template<typename Count>
  void AddPoints(std::vector<KnownRows::Point>& points, Count count) const {
    size_t begin = 0;
    for (const auto& [key, row] : quantiles) {
      const size_t end = row + 1;
      if (const size_t known = count(begin, end)) {
        points.push_back({key, known});
      }
      begin = end;
    }
  }

  void AddPoints(std::vector<KnownRows::Point>& points) const {
    AddPoints(points, [](size_t begin, size_t end) { return end - begin; });
  }

  std::vector<duckdb::sel_t> rows;
  std::vector<Quantile> quantiles;
  std::string bound;
};

class BatchSorter {
 public:
  BatchSorter(const KeyedRows& columns, size_t limit, size_t most_rows)
    : _columns{columns},
      _limit{limit},
      _most_rows{most_rows},
      _keys{columns.KeyTypes(), columns.KeyModifiers(), columns.KeyRanges()} {}

  SortedBatch Sort(const duckdb::DataChunk& rows, size_t begin);

 private:
  const KeyedRows& _columns;
  const size_t _limit;
  const size_t _most_rows;
  KeyVectors _keys;
  ordering::SortBuffer<ordering::WordRow> _items;
};

inline size_t BatchRows(size_t limit, size_t threads, size_t least,
                        size_t most) {
  return std::clamp(limit / (2 * threads), least, most);
}

inline size_t MostCountedRows(size_t limit, size_t threads) {
  return std::min(limit, std::max<size_t>(2 * limit / threads, 16));
}

}  // namespace irs
