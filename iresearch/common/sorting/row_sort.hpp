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

#include <memory>
#include <span>
#include <vector>

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/sorting/loser_tree.hpp"
#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/storage/arena_allocator.hpp"

namespace duckdb {

class RowSort {
 public:
  RowSort(const std::vector<LogicalType>& types,
          std::vector<OrderModifiers> modifiers, idx_t capacity);

  static idx_t Bytes(idx_t key_width, idx_t rows, idx_t key_bytes);

  void Append(DataChunk& keys);

  void Sort(std::span<sel_t> order);

  void SortRun();
  idx_t MergeRuns(std::span<sel_t> order);

 private:
  std::vector<OrderModifiers> modifiers;
  idx_t sort_width;
  SortKeyType sort_key_type;
  idx_t capacity;
  idx_t count;
  AllocatedData keys;
  ArenaAllocator heap;
  std::unique_ptr<data_ptr_t[]> targets;
  std::vector<idx_t> offsets;
  DataChunk blobs;
  std::vector<idx_t> run_ends;
  std::vector<idx_t> run_next;
  LoserTree<> tree;
};

}  // namespace duckdb
