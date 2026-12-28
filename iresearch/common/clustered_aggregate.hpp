////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <bit>
#include <memory>
#include <span>
#include <string>

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/validity_range.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/common/vector_size.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class Vector;
struct ClusteredAggrState;

using DictProps = std::unique_ptr<int64_t[]>;

static_assert(std::has_single_bit(STANDARD_VECTOR_SIZE));

// Users of I64VectorSumSafe accumulate sum into int64_t. One bit is for sign,
// and there are log2(vector size) bits occupied by Vector values, so we can
// guarantee no overflow if at most 64 - 1 - log2(size) bits are set.
static constexpr uint64_t VECTOR_SIZE_LOG2 =
  std::countr_zero(STANDARD_VECTOR_SIZE);
static constexpr uint64_t SUM_OVERFLOW_MAX_BITS = 64 - 1 - VECTOR_SIZE_LOG2;
static constexpr uint64_t SUM_OVERFLOW_MASK =
  ~((uint64_t(1) << SUM_OVERFLOW_MAX_BITS) - 1);
static inline bool I64VectorSumSafe(int64_t v) {
  return ((static_cast<uint64_t>(v) ^ static_cast<uint64_t>(v >> 63)) &
          SUM_OVERFLOW_MASK) == 0;
}

//! Per-chunk tuple clustering by group. Built once and passed to aggregate
//! kernels. Clustered-aware kernels can use per-run accumulation; everyone else
//! keeps the regular scatter path over input-order addresses.
struct ClusteredAggr {
  static constexpr idx_t RUNLENGTH_THRESHOLD = 6;
  static constexpr idx_t MAX_RUNS = STANDARD_VECTOR_SIZE;
  static constexpr idx_t HOTKEYS_LOG2 = 5;
  static constexpr idx_t MAX_HOTKEYS = idx_t(1) << HOTKEYS_LOG2;
  static constexpr idx_t SAMPLE_SIZE = 128;
  static constexpr idx_t HASHTAB_LOG2 = 11;
  static constexpr idx_t HASHTAB_SZ = idx_t(1) << HASHTAB_LOG2;
  static constexpr idx_t SLOT_GRP_BITS = 13;
  static constexpr idx_t SLOT_CURSOR_BITS = (HOTKEYS_LOG2 + 1) + SLOT_GRP_BITS;
  static constexpr idx_t SLOT_GID_BITS =
    64 - (SLOT_GRP_BITS + SLOT_CURSOR_BITS);
  static constexpr idx_t MAX_GID_COUNT = idx_t(1) << SLOT_GID_BITS;
  static constexpr uint64_t FREE_SLOT = ~uint64_t(0);

  struct RowRange {
    idx_t begin;
    idx_t count;

    idx_t operator[](idx_t i) const { return begin + i; }

    template<typename Visit>
    void VisitValid(const ValidityMask& validity, idx_t from,
                    Visit&& visit) const {
      if (validity.CannotHaveNull()) {
        for (idx_t i = from; i < count; ++i) {
          visit(begin + i);
        }
        return;
      }
      for (const auto [row, rows, valid] :
           ValidityWords(validity, begin + from, begin + count)) {
        if (valid == ValidityMask::EntryWithValidBits(rows)) {
          for (idx_t i = 0; i < rows; ++i) {
            visit(row + i);
          }
        } else {
          for (auto bits = valid; bits != 0; bits &= bits - 1) {
            visit(row + static_cast<idx_t>(std::countr_zero(bits)));
          }
        }
      }
    }
  };

  struct RowList {
    const sel_t* rows;
    idx_t count;

    idx_t operator[](idx_t i) const { return rows[i]; }

    template<typename Visit>
    void VisitValid(const ValidityMask& validity, idx_t from,
                    Visit&& visit) const {
      if (validity.CannotHaveNull()) {
        for (idx_t i = from; i < count; ++i) {
          visit(idx_t(rows[i]));
        }
        return;
      }
      for (idx_t i = from; i < count; ++i) {
        const idx_t row = rows[i];
        if (validity.RowIsValidUnsafe(row)) {
          visit(row);
        }
      }
    }
  };

  struct GroupRun {
    data_ptr_t state;  //! caller fills this after TryClustered; advanced
                       //! between aggregates
    const sel_t* sel;  //! points to the tuple positions for this run
    uint64_t gid;      //! raw group id for this run
    idx_t count;       //! number of tuples in this group
    idx_t begin;       //! first tuple position of a run without sel

    idx_t Row(idx_t i) const { return sel ? sel[i] : begin + i; }

    template<typename Visit>
    void VisitRows(Visit&& visit) const {
      if (sel) {
        visit(RowList{sel, count});
      } else {
        visit(RowRange{begin, count});
      }
    }
  };

  ClusteredAggr() : group_runs(&single_run) {}
  ClusteredAggr(std::span<GroupRun> runs, const ClusteredAggrState& state)
    : state(&state), n_group_runs(runs.size()), group_runs(runs.data()) {}

  struct RunRange {
    const GroupRun* begin_ptr;
    const GroupRun* end_ptr;
    const GroupRun* begin() const { return begin_ptr; }
    const GroupRun* end() const { return end_ptr; }
    idx_t size() const { return static_cast<idx_t>(end_ptr - begin_ptr); }
    const GroupRun& operator[](idx_t i) const { return begin_ptr[i]; }
  };
  RunRange runs() const {
    return RunRange{group_runs, group_runs + n_group_runs};
  }

  template<typename Visit>
  void VisitRuns(const UnifiedVectorFormat& format, Visit&& visit) const {
    const auto* selected = SelectedRows(format);
    for (const auto& run : runs()) {
      if (selected) {
        visit(run.state, RowList{selected, run.count});
        selected += run.count;
      } else {
        run.VisitRows([&](const auto& rows) { visit(run.state, rows); });
      }
    }
  }

  const ClusteredAggrState* state = nullptr;

  //! Initialize a single run covering 0..count-1 for one aggregate state.
  void SetSingleRun(data_ptr_t state_ptr, idx_t count);

  //! Advance all run state pointers by payload_size.
  void AdvanceStates(idx_t payload_size);

  template<typename GET_STATE>
  void InitializeStates(GET_STATE&& get_state) {
    for (idx_t r = 0; r < n_group_runs; r++) {
      group_runs[r].state = get_state(group_runs[r].gid);
    }
  }

 private:
  friend struct ClusteredAggrState;

  const sel_t* SelectedRows(const UnifiedVectorFormat& format) const;

  //! Build a clustered permutation of 0..count-1 from group ids into runs.
  //! On success fills runs[].sel/gid/count.
  bool TryClustered(const uint64_t* group_ids, sel_t count, sel_t* arena,
                    uint64_t* slots, GroupRun* runs);

  idx_t n_group_runs = 0;
  GroupRun single_run;
  GroupRun* group_runs;

  mutable const sel_t* cached_dict_sel = nullptr;
};

//! Scratch state shared by GroupedAggregateHashTable and
//! PerfectAggregateHashTable.
struct ClusteredAggrState {
  std::unique_ptr<sel_t[]> arena;
  std::unique_ptr<uint64_t[]> slots;
  std::unique_ptr<ClusteredAggr::GroupRun[]> group_runs;
  mutable std::unique_ptr<sel_t[]> composed_sel_data;
  bool all_clustered = false;
  idx_t n_clustered = 0;
  idx_t skipped_opportunities = 0;
  idx_t retry_backoff = 1;

  mutable irs::containers::FlatHashMap<std::string, DictProps> dict_props;

  void Initialize();
  bool TryBuild(ClusteredAggr& clustered, const uint64_t* group_ids,
                idx_t count);
  void BuildRuns(ClusteredAggr& clustered, const sel_t starts[], idx_t runs,
                 const data_ptr_t groups[], idx_t state_offset);
  optional_ptr<const DictProps> GetDictProps(const Vector& input) const;
};

}  // namespace duckdb
