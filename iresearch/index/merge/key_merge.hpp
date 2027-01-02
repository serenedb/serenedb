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

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/item.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/utils/sort/presorted_merge.hpp"

namespace irs {

struct KeyColumn {
  field_id id;
  duckdb::LogicalType type;
};

struct MergeKeys {
  MergeKeys(const MergeDocMap& doc_map, std::span<const SortKey> spec);

  std::vector<KeyColumn> columns;
  std::vector<duckdb::LogicalType> types;
  std::vector<duckdb::OrderModifiers> modifiers;
};

std::vector<size_t> OrderByFirstRow(const MergeDocMap& doc_map,
                                    std::span<const SortKey> spec);

class KeyOrder {
 public:
  static constexpr uint64_t kNotIsolated = std::numeric_limits<uint64_t>::max();

  enum class PhaseKind : uint8_t {
    Init,
    Concat,
    SortRuns,
    Split,
    Locate,
    PlanParts,
    Expand,
    Isolate,
    Finish,
  };

  struct Phase {
    PhaseKind kind = PhaseKind::Init;
    uint32_t items = 0;
    uint64_t cost = 0;
  };

  struct ItemMemory {
    uint64_t open = 0;
    uint64_t held = 0;
  };

  KeyOrder(MergeDocMap& doc_map, const std::vector<SortKey>& spec,
           const duckdb::GlobalObjectCache::Scope* cache, bool presorted = true)
    : _doc_map{doc_map},
      _keys{doc_map, spec},
      _cache{cache},
      _presorted{presorted} {}

  KeyOrder(const KeyOrder&) = delete;
  KeyOrder& operator=(const KeyOrder&) = delete;

  void Begin(size_t partitions);

  std::span<const Phase> Phases() const noexcept { return _phases; }

  std::unique_ptr<MergeItem> StartItem(size_t phase, size_t index);

  ItemMemory Memory(size_t phase, size_t index) const;

  bool Permuted() const noexcept { return _permuted; }

  uint64_t IsolatedBegin(size_t input) const noexcept {
    return _isolated[input];
  }

  const MergeOrder& Order() const noexcept { return *_order; }

 private:
  class ConcatItem;
  class ExpandItem;

  struct Span {
    uint64_t first = std::numeric_limits<uint64_t>::max();
    uint64_t last = 0;
  };

  struct Part {
    uint64_t next = 0;
    uint64_t end = 0;
    uint64_t memory = 0;
    std::vector<Span> spans;
  };

  const SegmentView& Reader(size_t input) const {
    return *_doc_map[input].reader;
  }

  void PlanParts();

  uint64_t CursorBytes(uint64_t rows) const noexcept;

  uint64_t PartitionBytes() const noexcept {
    return STANDARD_VECTOR_SIZE * (_key_row_bytes + sizeof(PresortedRun));
  }

  void Place(size_t partition, size_t input, uint64_t begin, uint64_t count);

  void IsolateInputs();

  MergeDocMap& _doc_map;
  MergeKeys _keys;
  const duckdb::GlobalObjectCache::Scope* _cache;
  bool _presorted;
  bool _permuted = false;
  uint64_t _rows = 0;
  KeyFootprint _footprint;
  uint64_t _key_row_bytes = 0;
  uint64_t _cursor_row_bytes = 0;
  uint64_t _expand_bytes = 0;
  std::vector<Phase> _phases;
  std::optional<PresortedMerge> _merge;
  std::optional<PresortedPartitionState> _partition;
  std::vector<uint64_t> _isolated;
  std::optional<MergeOrder> _order;
  std::vector<Part> _parts;
};

struct TermFootprint {
  uint64_t docs = 0;
  uint64_t entry_bytes = 0;

  void Add(const TermFootprint& other) noexcept;
  uint64_t Bytes() const noexcept;
};

struct SortFootprint {
  uint64_t rows = 0;
  uint64_t widest_column = 0;
  TermFootprint widest_term;
  KeyFootprint keys;
};

SortFootprint InputSortFootprint(const SegmentView& input,
                                 std::span<const SortKey> spec);

TermFootprint WidestTerm(const SegmentView& input);

void AddSortFootprint(SortFootprint& total,
                      const SortFootprint& input) noexcept;

uint64_t PermutedMergeBytes(const SortFootprint& total) noexcept;

}  // namespace irs
