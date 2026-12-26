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

#include <absl/container/fixed_array.h>

#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/sorting/loser_tree.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/function/create_sort_key.hpp"

namespace duckdb {

class PresortedMergeReader {
 public:
  virtual ~PresortedMergeReader() = default;

  virtual void Read(idx_t begin, idx_t count, DataChunk& keys) = 0;
};

class PresortedMergeInput {
 public:
  virtual ~PresortedMergeInput() = default;

  virtual idx_t Count() const = 0;
  virtual std::unique_ptr<PresortedMergeReader> CreateReader() const = 0;
};

struct PresortedRun {
  idx_t input;
  idx_t begin;
  idx_t count;
};

class PresortedKeyEncoder {
 public:
  PresortedKeyEncoder(const std::vector<LogicalType>& types,
                      const std::vector<OrderModifiers>& modifiers);

  void Load(PresortedMergeReader& reader, idx_t begin, idx_t count,
            DataChunk& keys);
  string_t Encode(PresortedMergeReader& reader, idx_t row);

 private:
  const std::vector<OrderModifiers>& modifiers;
  DataChunk chunk;
  DataChunk row_key;
};

struct PresortedKeyRow {
  std::string key;
  idx_t input;
  idx_t row;
};

struct PresortedPartitionState {
  idx_t max_partitions;
  bool sampling;
  std::vector<std::unique_ptr<PresortedMergeReader>> readers;
  std::vector<std::vector<PresortedKeyRow>> sampled;
  std::vector<std::reference_wrapper<const PresortedKeyRow>> splits;
  std::vector<std::vector<idx_t>> located;
};

struct PresortedCursor {
  idx_t input;
  idx_t next;
  idx_t end;
  std::unique_ptr<PresortedMergeReader> reader;
  DataChunk keys;
  const string_t* data = nullptr;
  idx_t window_begin = 0;
  idx_t size = 0;
  idx_t at = 0;
  bool done = false;

  const string_t& Head() const { return data[at]; }
  idx_t HeadRow() const { return window_begin + at; }
  idx_t WindowEnd() const { return window_begin + size; }
};

class PresortedMergeState {
 public:
  PresortedMergeState(
    std::span<const std::shared_ptr<PresortedMergeInput>> inputs,
    std::span<const idx_t> begins, std::span<const idx_t> ends,
    const std::vector<LogicalType>& types,
    const std::vector<OrderModifiers>& modifiers);

  bool Done() const { return done; }

  void Merge(std::vector<PresortedRun>& runs, idx_t max_runs);

 private:
  void Load(PresortedCursor& cursor);
  void Advance(PresortedCursor& cursor, idx_t end);
  bool HeadBefore(idx_t a, idx_t b) const;
  idx_t RunnerUp() const;
  idx_t RunEnd(PresortedCursor& cursor, idx_t rival);

  absl::FixedArray<PresortedCursor> cursors;
  PresortedKeyEncoder encoder;
  LoserTree<> tree;
  idx_t last = 0;
  bool started = false;
  bool done;
};

class PresortedMerge {
 public:
  PresortedMerge(std::vector<LogicalType> key_types,
                 std::vector<OrderModifiers> modifiers,
                 std::vector<std::shared_ptr<PresortedMergeInput>> inputs);

  PresortedMerge(const PresortedMerge&) = delete;
  PresortedMerge& operator=(const PresortedMerge&) = delete;

  PresortedPartitionState BeginPartition(idx_t max_partitions) const;
  void Sample(PresortedPartitionState& state, idx_t input) const;
  void Split(PresortedPartitionState& state) const;
  void Locate(PresortedPartitionState& state, idx_t input) const;
  void EndPartition(PresortedPartitionState& state);
  idx_t PartitionCount() const;
  idx_t PartitionBegin(idx_t partition, idx_t input) const;
  PresortedMergeState BeginMerge(idx_t partition) const;

 private:
  std::vector<LogicalType> key_types;
  std::vector<OrderModifiers> modifiers;
  std::vector<std::shared_ptr<PresortedMergeInput>> inputs;
  std::vector<std::vector<idx_t>> bounds;
};

}  // namespace duckdb
