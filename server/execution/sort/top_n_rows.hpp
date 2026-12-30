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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/pairwise_merge.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/sort/key_vectors.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/known_rows.hpp"

namespace irs {

class TopNRows {
 public:
  enum class Texts : uint8_t {
    Copied,
    Borrowed,
  };

  TopNRows(duckdb::Allocator& allocator, const KeyedRows& columns, Texts texts,
           size_t threads, KnownRows& known);

  TopNRows(const TopNRows&) = delete;
  TopNRows& operator=(const TopNRows&) = delete;

  static size_t BytesFor(const KeyedRows& columns, size_t rows);
  size_t GrowthWith(size_t added) const;
  void Expect(size_t rows);
  void CountDropped(size_t rows) { _dropped += rows; }
  void Add(const duckdb::DataChunk& input, const duckdb::DataChunk& orders);
  static size_t RequestsPerCut(size_t limit) {
    constexpr size_t kKeptPerRequest = 1024;
    return limit / kKeptPerRequest;
  }

  void Cut();
  void PublishCut();
  void Tighten();
  void ShareKeys(TopNRows& other);
  bool IsBetterBaseThan(const TopNRows& other) const;
  void Merge(const TopNRows& other);
  std::vector<duckdb::sel_t> Sort();
  void Clear();

  duckdb::DataChunk& Rows() { return _rows; }
  size_t AllocatedBytes() const {
    return _rows.GetAllocationSize() + _best.capacity() * sizeof(WordRow);
  }
  std::span<const ordering::WordRow> Best() const { return _best; }
  bool AreBestIn(const duckdb::SortKeyBoundary& boundary) const;
  template<typename ComesFirst>
  void PutFirst(ComesFirst comes_first) {
    std::partition(_best.begin(), std::prev(_best.end()), comes_first);
  }

 private:
  using WordRow = ordering::WordRow;

  void Initialize(duckdb::DataChunk& rows, size_t least) const;
  void SetKeys(KeyVectors& keys, const duckdb::DataChunk& rows) const;
  void ReloadWords();
  void Append(const duckdb::DataChunk& source, std::span<const WordRow> added);
  void Share();
  void SpaceCuts(size_t added);
  void DropCutRows();
  bool IsCutToLimit() const { return _is_cut && _best.size() == _limit; }
  std::string LastKey() const {
    return _columns.SortKeyOf(_rows, _best.back().row);
  }
  bool IsBefore(const WordRow& row, const TopNRows& other,
                const WordRow& other_row) const;

  duckdb::Allocator& _allocator;
  const KeyedRows& _columns;
  const Texts _texts;
  KnownRows& _known;
  const size_t _limit;
  const bool _shares;
  const size_t _batch_rows;

  duckdb::DataChunk _input;
  KeyVectors _input_keys;
  ScratchVector<WordRow> _added;
  duckdb::SelectionVector _added_sel{STANDARD_VECTOR_SIZE};

  duckdb::DataChunk _rows;
  KeyVectors _keys;
  ScratchVector<WordRow> _best;
  size_t _uncut = 0;
  size_t _requests = 0;
  size_t _dropped = 0;
  size_t _cut_after;
  size_t _rows_at_cut = 0;
  bool _is_cut = false;

  BatchKeys _batch_keys;
  std::vector<KnownRows::Point> _points;
  size_t _shared = 0;
  Published<std::string>::Reader _bound;
};

class TopNMerge {
 public:
  void Add(std::unique_ptr<TopNRows> rows) {
    rows->Cut();
    _merge.Add(std::move(rows), [](std::unique_ptr<TopNRows>& best,
                                   std::unique_ptr<TopNRows>& other) {
      best->ShareKeys(*other);
      if (other->IsBetterBaseThan(*best)) {
        std::swap(best, other);
      }
      best->Merge(*other);
    });
  }

  std::unique_ptr<TopNRows> Take() { return _merge.Take(); }

 private:
  PairwiseMerge<std::unique_ptr<TopNRows>> _merge;
};

}  // namespace irs
