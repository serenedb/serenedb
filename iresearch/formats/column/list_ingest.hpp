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

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/write_chunk.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/kept_hash.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

WriteChunk RefChunk(const duckdb::Vector& vec, duckdb::idx_t count);

void SliceChunks(TrackedVector<WriteChunk>& out, const duckdb::Vector& vec,
                 duckdb::idx_t base, duckdb::idx_t count);

struct ListRep {
  uint64_t offset;
  uint32_t chunk;
  uint32_t length;
  uint32_t code;
  uint32_t next;
};

class ListKeys {
 public:
  static constexpr size_t kSource = 0;
  static constexpr size_t kStore = 1;

  void SetChunk(size_t index, const duckdb::Vector& child) {
    _chunks[index].Assign(child);
  }

  void Clear() noexcept { _chunks = {}; }

  inline bool Equal(size_t chunk, uint64_t offset, uint64_t source_offset,
                    uint64_t length) const;

 private:
  enum class Kind : uint8_t {
    Fixed,
    String,
    Struct,
    List,
    Array,
  };

  struct Node {
    duckdb::UnifiedVectorFormat format;
    Kind kind = Kind::Fixed;
    bool flat = false;
    bool all_valid = false;
    duckdb::idx_t width = 0;
    std::vector<Node> children;

    void Assign(const duckdb::Vector& vec);

    duckdb::idx_t Index(uint64_t e) const {
      return flat ? e : format.sel->get_index(e);
    }

    bool Valid(uint64_t e) const {
      return all_valid || format.validity.RowIsValid(Index(e));
    }

    inline bool RangeValid(uint64_t e, uint64_t length) const;

    const duckdb::data_t* At(uint64_t e) const {
      return format.data + Index(e) * width;
    }

    const duckdb::list_entry_t& Entry(uint64_t e) const {
      return reinterpret_cast<const duckdb::list_entry_t*>(
        format.data)[Index(e)];
    }

    const duckdb::string_t& Text(uint64_t e) const {
      return reinterpret_cast<const duckdb::string_t*>(format.data)[Index(e)];
    }

    inline bool Equal(uint64_t e, const Node& other, uint64_t f) const;

    inline bool EqualRange(uint64_t e, const Node& other, uint64_t f,
                           uint64_t length) const;
  };

  std::array<Node, 2> _chunks;
};

struct ListParts {
  ScratchVector<uint64_t> codes;
  TrackedVector<uint64_t> ends;
  TrackedVector<WriteChunk> elems;
  uint64_t elem_count = 0;
  uint64_t distinct = 0;
  uint64_t next_code = 0;
  uint64_t running = 0;
};

class ListIngest {
 public:
  ListIngest(const duckdb::LogicalType& type, bool borrow,
             uint64_t code_base = 0, uint64_t running = 0);

  void AddNulls(duckdb::idx_t count);

  void Add(const duckdb::Vector& vec, duckdb::idx_t off, duckdb::idx_t count);

  ListParts Take();

  uint64_t Bytes() const noexcept;

 private:
  static constexpr uint32_t kNoRep = std::numeric_limits<uint32_t>::max();
  static constexpr uint32_t kNullList = std::numeric_limits<uint32_t>::max();
  static constexpr uint64_t kProbeEvery = 8 * STANDARD_VECTOR_SIZE;
  static constexpr size_t kProbeLists = 512;
  static constexpr size_t kHashedTogether = 512;

  struct Fresh {
    uint32_t rep;
    size_t picked;
  };

  struct SourceCode {
    uint32_t source = 0;
    uint32_t code = 0;
  };

  enum class RunKind : uint8_t {
    Null,
    Known,
    Repeats,
    TooLong,
    LookUp,
  };

  struct Run {
    uint16_t begin;
    RunKind kind;
  };

  struct Block {
    std::array<Run, kHashedTogether + 1> runs;
    std::array<duckdb::sel_t, kHashedTogether> lookups;
    size_t run_count = 0;
    size_t lookup_count = 0;
    size_t null_count = 0;
    const duckdb::list_entry_t* last_list = nullptr;
  };

  void Reset(uint64_t code_base, uint64_t running);

  duckdb::Vector& Tail();

  void FlushTail();

  bool IsKnown(duckdb::idx_t idx) const noexcept {
    return idx < _source_codes.size() &&
           _source_codes[idx].source == _source_number;
  }

  uint64_t KnownCode(duckdb::idx_t idx) const noexcept {
    return _code_base + _source_codes[idx].code;
  }

  void AddTrackedRows(const duckdb::Vector& vec,
                      const duckdb::UnifiedVectorFormat& parent,
                      const duckdb::list_entry_t* entries, duckdb::idx_t off,
                      std::span<uint64_t> codes);

  void ReadRuns(const duckdb::UnifiedVectorFormat& parent,
                const duckdb::list_entry_t* entries, bool is_tracked,
                duckdb::idx_t off, size_t count, Block& block);

  std::span<const duckdb::hash_t> HashRows(const duckdb::Vector& vec,
                                           std::span<duckdb::sel_t> rows);

  uint64_t CodeOf(const duckdb::list_entry_t& entry, uint64_t hash);

  uint64_t NewCode(const duckdb::list_entry_t& entry, uint32_t rep);

  void AddRows(const duckdb::Vector& vec,
               const duckdb::UnifiedVectorFormat& parent,
               const duckdb::list_entry_t* entries, duckdb::idx_t off,
               duckdb::idx_t count);

  void OpenWindow() noexcept {
    _window_rows = 0;
    _window_lists = 0;
  }

  bool Repetitive(const duckdb::Vector& vec,
                  const duckdb::UnifiedVectorFormat& parent, duckdb::idx_t off,
                  duckdb::idx_t count);

  inline uint64_t NullCode();

  void NumberNulls(std::span<uint64_t> codes);

  void AddDistinct(const duckdb::UnifiedVectorFormat& parent,
                   const duckdb::list_entry_t* entries,
                   const duckdb::Vector& child, duckdb::idx_t off,
                   duckdb::idx_t count);

  void AppendRange(const duckdb::Vector& child, uint64_t begin,
                   uint64_t length);

  bool TrackSource(const duckdb::Vector& vec);

  void Forget();

  inline bool Matches(uint32_t rep, const duckdb::list_entry_t& entry) const;

  void Store(const duckdb::Vector& child);

  duckdb::LogicalType _child_type;
  uint32_t _source_number = 0;
  bool _borrow;
  bool _dedup = true;
  bool _sequence = true;
  uint64_t _code_base = 0;
  uint64_t _next_code = 0;
  uint64_t _last_code = 0;
  uint64_t _running = 0;
  uint64_t _elem_base = 0;
  uint64_t _window_rows = 0;
  uint64_t _window_lists = 0;
  uint64_t _off_rows = 0;
  TrackedVector<uint64_t> _probe;
  ScratchVector<uint64_t> _codes;
  TrackedVector<uint64_t> _ends;
  TrackedVector<WriteChunk> _elems;
  std::optional<duckdb::Vector> _tail;
  ListKeys _keys;
  TrackedFlatHashMap<containers::HashKey, uint32_t, containers::KeptHash>
    _heads;
  TrackedVector<ListRep> _reps;
  TrackedVector<Fresh> _fresh;
  TrackedVector<duckdb::sel_t> _picked;
  std::optional<duckdb::Vector> _hashes;
  TrackedVector<duckdb::sel_t> _lookups;
  std::string _source;
  TrackedVector<SourceCode> _source_codes;
};

}  // namespace irs
