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

#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"

namespace duckdb {

//! Direct integer lookup for JoinHashTable.
class PerfectHashJoinTable {
 public:
  enum class Type : uint8_t {
    BITMAP,
    ROWS,
    RUNS,
    DICTIONARY,
  };

  PerfectHashJoinTable(Type type, bool nulls_equal, bool track_matches)
    : nulls_equal(nulls_equal), track_matches(track_matches), type(type) {
    D_ASSERT(type != Type::DICTIONARY);
    D_ASSERT(!track_matches || type == Type::BITMAP);
  }
  virtual ~PerfectHashJoinTable();

  static std::unique_ptr<PerfectHashJoinTable> Create(PhysicalType key_type,
                                                      Type type,
                                                      bool nulls_equal,
                                                      bool track_matches);

  //! Accumulate bounds before allocating the directory, independently of
  //! runtime filters.
  virtual void UpdateBounds(const Vector& keys) = 0;
  virtual void MergeBounds(const PerfectHashJoinTable& other) = 0;
  //! Allocation size including match tracking, or zero for an unaffordable
  //! domain.
  virtual idx_t EstimateSize(idx_t build_count,
                             idx_t pointer_table_size) const = 0;
  virtual bool Initialize(Allocator& allocator, idx_t build_count,
                          idx_t pointer_table_size) = 0;
  //! Returns whether duplicate keys produced a chain.
  virtual bool Insert(const Vector& rows, const TupleDataLayout& layout,
                      idx_t pointer_offset, bool parallel) = 0;
  virtual idx_t PlaceRows(const Vector& rows, const TupleDataLayout& layout,
                          std::span<data_ptr_t> placed,
                          std::span<uint32_t> positions, bool parallel) = 0;
  virtual bool RebuildWithRoom(Allocator& allocator,
                               std::span<const data_ptr_t> rows,
                               const TupleDataLayout& layout,
                               idx_t max_bytes) = 0;
  virtual bool InsertDistinct(std::span<const data_ptr_t> rows,
                              const TupleDataLayout& layout) = 0;
  virtual void GetRowPointers(const Vector& keys,
                              optional_ptr<const SelectionVector> sel,
                              idx_t& count, Vector& pointers,
                              SelectionVector& matches) const = 0;
  virtual idx_t ProbeMembership(const Vector& keys,
                                std::unique_ptr<bool[]>& found_match) const = 0;
  virtual idx_t ProbeDictionary(const Vector& keys, SelectionVector& probe_sel,
                                SelectionVector& build_sel) const = 0;
  virtual idx_t ProbeRuns(const Vector& keys, SelectionVector& probe_sel,
                          std::span<uint32_t> begins, std::span<uint32_t> ends,
                          idx_t& matches) const = 0;
  //! Select retained rows by their equality group's match state.
  virtual idx_t SelectMatches(std::span<const data_ptr_t> rows,
                              const TupleDataLayout& layout, idx_t& offset,
                              std::span<data_ptr_t> result,
                              bool matched) const = 0;

  void InitializeEntries(idx_t from, idx_t to);
  idx_t GetRowsInKeyOrder(std::span<data_ptr_t> rows) const;
  void ConvertToDictionary(Allocator& allocator, idx_t pointer_offset);
  void UseRuns() {
    D_ASSERT(type == Type::ROWS && !entries.get());
    type = Type::RUNS;
  }
  void StartRuns();
  idx_t EntryCount() const { return entries.GetSize() / sizeof(uint64_t); }
  idx_t SizeInBytes() const {
    return entries.GetSize() + match_entries.GetSize();
  }
  Type GetType() const { return type; }
  bool TracksMatches() const { return track_matches; }
  bool IsBitmap() const { return type == Type::BITMAP; }

 protected:
  template<typename Self>
  auto GetEntries(this Self& self) {
    using Word =
      std::conditional_t<std::is_const_v<Self>, const uint64_t, uint64_t>;
    return std::span<Word>(reinterpret_cast<Word*>(self.entries.get()),
                           self.EntryCount());
  }
  template<typename Self>
  auto GetOffsets(this Self& self) {
    using Offset =
      std::conditional_t<std::is_const_v<Self>, const uint32_t, uint32_t>;
    return std::span<Offset>(reinterpret_cast<Offset*>(self.entries.get()),
                             self.entries.GetSize() / sizeof(uint32_t));
  }
  std::span<std::atomic<uint64_t>> GetAtomicEntries() {
    return {reinterpret_cast<std::atomic<uint64_t>*>(entries.get()),
            EntryCount()};
  }
  std::span<std::atomic<uint64_t>> GetMatchEntries() const {
    D_ASSERT(track_matches);
    return {reinterpret_cast<std::atomic<uint64_t>*>(match_entries.get()),
            EntryCount()};
  }

  static constexpr idx_t MAX_BYTES = 64ULL * 1024 * 1024;
  AllocatedData entries;
  mutable AllocatedData match_entries;
  idx_t dense_slots = 0;
  const bool nulls_equal;
  const bool track_matches;

 private:
  Type type;
};

}  // namespace duckdb
