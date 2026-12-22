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
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/key_vectors.hpp"
#include "iresearch/common/sorting/keyed_rows.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"

namespace irs {

class TopNRows {
 public:
  TopNRows(duckdb::Allocator& allocator, const KeyedRows& columns, size_t limit,
           duckdb::SortKeyBoundary& boundary);

  TopNRows(const TopNRows&) = delete;
  TopNRows& operator=(const TopNRows&) = delete;

  void Add(const duckdb::DataChunk& input, const duckdb::DataChunk& orders);
  void ShareQuantiles();
  void Cut();
  bool IsBetterBaseThan(const TopNRows& other) const;
  void Merge(const TopNRows& other);
  std::vector<duckdb::sel_t> Sort();
  void Clear();

  size_t Size() const { return _best.size(); }
  duckdb::DataChunk& Rows() { return _rows; }

  template<typename Visit>
  void VisitRows(Visit visit) const {
    for (const ordering::WordRow& row : _best) {
      visit(row.row);
    }
  }

 private:
  using WordRow = ordering::WordRow;

  void SetKeys(KeyVectors& keys, const duckdb::DataChunk& rows) const;
  void Append(const duckdb::DataChunk& source, std::span<const WordRow> added);
  void DropCutRows();
  bool IsBefore(const WordRow& row, const TopNRows& other,
                const WordRow& other_row) const;
  std::string KeyOf(const WordRow& row) const;

  duckdb::Allocator& _allocator;
  const KeyedRows& _columns;
  const size_t _limit;
  duckdb::SortKeyBoundary& _boundary;

  duckdb::DataChunk _input;
  KeyVectors _input_keys;
  ScratchVector<WordRow> _added;
  duckdb::SelectionVector _added_sel{STANDARD_VECTOR_SIZE};

  duckdb::DataChunk _rows;
  KeyVectors _keys;
  std::vector<WordRow> _best;
  size_t _next_cut;

  std::optional<size_t> _producer;
  size_t _next_report;
};

template<typename Run>
class PairwiseMerge {
 public:
  void Add(std::unique_ptr<Run> run) {
    run->Cut();
    while (true) {
      std::unique_ptr<Run> other;
      {
        const absl::MutexLock guard{_mutex};
        if (!_merged) {
          _merged = std::move(run);
          return;
        }
        other = std::move(_merged);
      }
      if (other->IsBetterBaseThan(*run)) {
        std::swap(run, other);
      }
      run->Merge(*other);
    }
  }

  std::unique_ptr<Run> Take() {
    const absl::MutexLock guard{_mutex};
    return std::move(_merged);
  }

 private:
  absl::Mutex _mutex;
  std::unique_ptr<Run> _merged ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs
