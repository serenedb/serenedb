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
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/border.hpp"
#include "iresearch/utils/sort/key_chunk.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/sorted_merge.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"

namespace irs {

class PresortedMergeReader {
 public:
  virtual ~PresortedMergeReader() = default;

  virtual void Read(uint64_t begin, uint64_t count,
                    duckdb::DataChunk& keys) = 0;
};

class PresortedMergeInput {
 public:
  virtual ~PresortedMergeInput() = default;

  virtual uint64_t Count() const = 0;
  virtual KeyRange Range(size_t, const duckdb::LogicalType& type,
                         const duckdb::OrderModifiers& modifiers) const {
    return KeyRange::Of(type, modifiers);
  }
  virtual std::unique_ptr<PresortedMergeReader> CreateReader() const = 0;
};

struct PresortedRun {
  uint64_t input;
  uint64_t begin;
  uint64_t count;
};

using KeyBorder = ordering::Border<ordering::WordRow>;

struct PresortedSamples {
  TrackedVector<std::unique_ptr<KeyChunk>> keys;
  TrackedVector<uint64_t> rows;

  KeyBorder At(size_t input, size_t i) const {
    return {keys[i / KeyChunk::kRows]->Item(i % KeyChunk::kRows), input,
            rows[i]};
  }
};

struct PresortedPartitionState {
  uint64_t max_partitions;
  bool sampling;
  TrackedVector<std::unique_ptr<PresortedMergeReader>> readers;
  TrackedVector<PresortedSamples> samples;
  TrackedVector<KeyBorder> splits;
  TrackedVector<TrackedVector<uint64_t>> located;
};

class PresortedMergeState {
 public:
  static constexpr uint64_t kRowsPerRead = STANDARD_VECTOR_SIZE / 2;

  PresortedMergeState(
    const KeyLayout& layout,
    std::span<const std::shared_ptr<PresortedMergeInput>> inputs,
    std::span<const uint64_t> begins, std::span<const uint64_t> ends);

  bool Done() const { return _done; }

  void Merge(std::vector<PresortedRun>& runs, uint64_t max_runs);

 private:
  class Source {
   public:
    using Item = ordering::WordRow;
    using Keys = KeyLayout::Keys;

    static constexpr size_t kRowsPerRead = PresortedMergeState::kRowsPerRead;

    struct Cursor {
      size_t input;
      uint64_t begin;
      uint64_t end;
      std::unique_ptr<PresortedMergeReader> reader;
      std::unique_ptr<KeyChunk> probe;
      TrackedVector<std::unique_ptr<KeyChunk>> chunks;
    };

    Source(const KeyLayout& layout,
           std::span<const std::shared_ptr<PresortedMergeInput>> inputs,
           std::span<const uint64_t> begins, std::span<const uint64_t> ends);

    const Cursor& CursorOf(size_t input) const { return _cursors[input]; }

    Keys SortKeys() const { return _layout.SortKeys(); }
    size_t Inputs() const { return _cursors.size(); }
    size_t Known(size_t input) const {
      return _cursors[input].end - _cursors[input].begin;
    }
    size_t RoundRows() const {
      constexpr size_t kLeast = size_t{1} << 12;
      constexpr size_t kLeastOfInput = 4;
      return std::max(kLeast, kLeastOfInput * _cursors.size());
    }

    size_t HeldEnd(size_t input, size_t row) const;
    Item At(size_t input, size_t row);
    std::optional<KeyBorder> Ahead(size_t input, size_t begin, size_t row);
    size_t Load(size_t input, size_t kept, size_t begin, size_t count,
                Item* to);

   private:
    static const KeyChunk* Held(const Cursor& cursor, uint64_t row);
    const KeyChunk& ReadChunk(Cursor& cursor, uint64_t kept, uint64_t row);

    const KeyLayout& _layout;
    TrackedVector<Cursor> _cursors;
    duckdb::DataChunk _rows;
  };

  bool Append(std::vector<PresortedRun>& runs, uint64_t max_runs,
              uint64_t input, uint64_t count);

  Source _source;
  ordering::SortedMerge<Source>::Buffers _buffers;
  std::optional<ordering::SortedMerge<Source>> _merge;
  ordering::MergedRows<ordering::WordRow> _next;
  TrackedVector<uint64_t> _next_rows;
  bool _done;
};

class PresortedMerge {
 public:
  static constexpr uint64_t kRowsPerRead = PresortedMergeState::kRowsPerRead;

  PresortedMerge(const std::vector<duckdb::LogicalType>& types,
                 const std::vector<duckdb::OrderModifiers>& modifiers,
                 std::vector<std::shared_ptr<PresortedMergeInput>> inputs);

  PresortedMerge(const PresortedMerge&) = delete;
  PresortedMerge& operator=(const PresortedMerge&) = delete;

  PresortedPartitionState BeginPartition(uint64_t max_partitions) const;
  void Sample(PresortedPartitionState& state, size_t input) const;
  void Split(PresortedPartitionState& state) const;
  void Locate(PresortedPartitionState& state, size_t input) const;
  void EndPartition(PresortedPartitionState& state);

  uint64_t PartitionCount() const;
  uint64_t PartitionBegin(size_t partition, size_t input) const {
    return _bounds[partition][input];
  }
  PresortedMergeState BeginMerge(size_t partition) const;

 private:
  std::vector<std::shared_ptr<PresortedMergeInput>> _inputs;
  KeyLayout _layout;
  TrackedVector<TrackedVector<uint64_t>> _bounds;
};

}  // namespace irs
