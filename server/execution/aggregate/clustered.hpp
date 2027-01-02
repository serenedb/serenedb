////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <bit>
#include <span>
#include <string>
#include <type_traits>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_range.hpp"

namespace duckdb {

class Vector;
struct ClusteredAggrState;

using DictProps = irs::TrackedArray<int64_t>;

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
  static constexpr idx_t LONG_RUN = 64;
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

    idx_t operator[](idx_t i) const { return begin + i; }
  };

  struct RowList {
    const sel_t* rows;

    idx_t operator[](idx_t i) const { return rows[i]; }
  };

  struct SelectedRowList {
    const sel_t* selected;
    const sel_t* rows;

    idx_t operator[](idx_t i) const { return selected[rows[i]]; }
  };

  template<typename ROWS, bool NULLS>
  struct RunRows {
    static constexpr bool CONSECUTIVE = std::is_same_v<ROWS, RowRange>;
    static constexpr bool CAN_HAVE_NULL = NULLS;

    ROWS rows;
    idx_t count;
    const ValidityMask* validity;

    idx_t operator[](idx_t i) const { return rows[i]; }

    bool IsValid(idx_t row) const {
      return !NULLS || validity->RowIsValidUnsafe(row);
    }

    idx_t CountValid() const {
      if constexpr (!NULLS) {
        return count;
      } else if constexpr (CONSECUTIVE) {
        return validity->CountValid(rows.begin, rows.begin + count);
      } else {
        idx_t valid = 0;
        for (idx_t i = 0; i < count; ++i) {
          valid += validity->RowIsValidUnsafe(rows[i]);
        }
        return valid;
      }
    }

    template<typename T>
    idx_t CopyValid(const T* values, T* copied) const {
      idx_t valid = 0;
      for (idx_t i = 0; i < count; ++i) {
        const idx_t row = rows[i];
        copied[valid] = values[row];
        valid += IsValid(row);
      }
      return valid;
    }

    template<typename Visit>
    IRS_FORCE_INLINE void VisitValid(idx_t from, Visit&& visit) const {
      if constexpr (NULLS && CONSECUTIVE) {
        if (count - from >= ValidityMask::BITS_PER_VALUE) {
          VisitValidWords(from, visit);
          return;
        }
      }
      for (idx_t i = from; i < count; ++i) {
        if (const idx_t row = rows[i]; IsValid(row)) {
          visit(row);
        }
      }
    }

    template<typename Visit>
      requires(CONSECUTIVE)
    IRS_FORCE_INLINE void VisitWithNulls(idx_t from, Visit&& visit) const {
      static constexpr int FEW_VALUES = 8;
      const auto visit_valid = [&](idx_t row)
                                 IRS_FORCE_INLINE { visit(row, true); };
      for (const auto word :
           ValidityWords(*validity, rows.begin + from, rows.begin + count)) {
        if (word.valid == ValidityMask::EntryWithValidBits(word.rows) ||
            std::popcount(word.valid) < FEW_VALUES) {
          VisitValidWord(word, visit_valid);
        } else {
          for (idx_t i = 0; i < word.rows; ++i) {
            visit(word.row + i, ((word.valid >> i) & 1) != 0);
          }
        }
      }
    }

   private:
    template<typename Visit>
    void VisitValidWords(idx_t from, Visit& visit) const {
      for (const auto word :
           ValidityWords(*validity, rows.begin + from, rows.begin + count)) {
        VisitValidWord(word, visit);
      }
    }

    template<typename Visit>
    IRS_FORCE_INLINE static void VisitValidWord(const ValidityWords::Word& word,
                                                Visit& visit) {
      if (word.valid == ValidityMask::EntryWithValidBits(word.rows)) {
        for (idx_t i = 0; i < word.rows; ++i) {
          visit(word.row + i);
        }
      } else {
        for (auto bits = word.valid; bits != 0; bits &= bits - 1) {
          visit(word.row + static_cast<idx_t>(std::countr_zero(bits)));
        }
      }
    }
  };

  struct GroupRun {
    data_ptr_t state;  //! caller fills this after TryClustered; advanced
                       //! between aggregates
    union {
      const sel_t* sel;  //! points to the tuple positions for this run
      idx_t begin;       //! first tuple position, if the runs are consecutive
    };
    idx_t count;   //! number of tuples in this group
    uint64_t gid;  //! raw group id for this run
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
  void VisitRuns(Visit&& visit) const {
    VisitRunsOf<false>(nullptr, visit);
  }

  template<bool ROWS_ONCE = false, typename Visit>
  void VisitRuns(const UnifiedVectorFormat& format, Visit&& visit) const {
    if (format.validity.CannotHaveNull()) {
      VisitSelectedRuns<ROWS_ONCE, false>(format, visit);
    } else {
      VisitSelectedRuns<ROWS_ONCE, true>(format, visit);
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

  template<bool CAN_HAVE_NULL, typename Visit>
  void VisitRunsOf(const ValidityMask* validity, Visit& visit) const {
    if (consecutive) {
      for (const auto& run : runs()) {
        visit(run.state, RunRows<RowRange, CAN_HAVE_NULL>{
                           {run.begin}, run.count, validity});
      }
    } else {
      for (const auto& run : runs()) {
        visit(run.state,
              RunRows<RowList, CAN_HAVE_NULL>{{run.sel}, run.count, validity});
      }
    }
  }

  template<bool ROWS_ONCE, bool CAN_HAVE_NULL, typename Visit>
  void VisitSelectedRuns(const UnifiedVectorFormat& format,
                         Visit& visit) const {
    if constexpr (ROWS_ONCE) {
      if (format.sel->IsSet() && !consecutive) {
        for (const auto& run : runs()) {
          visit(run.state,
                RunRows<SelectedRowList, CAN_HAVE_NULL>{
                  {format.sel->data(), run.sel}, run.count, &format.validity});
        }
        return;
      }
    }
    const auto* selected = SelectedRows(format);
    if (!selected) {
      VisitRunsOf<CAN_HAVE_NULL>(&format.validity, visit);
      return;
    }
    for (const auto& run : runs()) {
      visit(run.state, RunRows<RowList, CAN_HAVE_NULL>{
                         {selected}, run.count, &format.validity});
      selected += run.count;
    }
  }

  const sel_t* SelectedRows(const UnifiedVectorFormat& format) const;

  //! Build a clustered permutation of 0..count-1 from group ids into runs.
  //! On success fills runs[].sel/gid/count.
  bool TryClustered(const uint64_t* group_ids, sel_t count, sel_t* arena,
                    uint64_t* slots, GroupRun* runs);

  bool consecutive = true;
  idx_t n_group_runs = 0;
  GroupRun single_run;
  GroupRun* group_runs;

  mutable const sel_t* cached_dict_sel = nullptr;
};

//! Scratch state shared by GroupedAggregateHashTable and
//! PerfectAggregateHashTable.
struct ClusteredAggrState {
  static constexpr idx_t MOST_COUNTED_IDS = 64;
  static constexpr idx_t ROWS_PER_COUNTED_ID = 4;

  irs::TrackedArray<sel_t> arena;
  irs::TrackedArray<uint64_t> slots;
  irs::TrackedArray<ClusteredAggr::GroupRun> group_runs;
  mutable irs::TrackedArray<sel_t> composed_sel_data;
  bool all_clustered = false;
  bool only_counts_rows = false;
  idx_t n_clustered = 0;
  idx_t skipped_opportunities = 0;
  idx_t retry_backoff = 1;

  mutable irs::TrackedFlatHashMap<std::string, DictProps> dict_props;

  void Initialize();
  ClusteredAggr::GroupRun* AttachRuns(ClusteredAggr& clustered);
  bool TryBuild(ClusteredAggr& clustered, const uint64_t* group_ids,
                idx_t count);
  void BuildRuns(ClusteredAggr& clustered, const sel_t starts[], idx_t runs,
                 const data_ptr_t groups[], idx_t state_offset);
  template<typename ID>
  bool TryBuildCounts(ClusteredAggr& clustered, std::span<const ID> ids,
                      idx_t most_ids);
  optional_ptr<const DictProps> GetDictProps(const Vector& input) const;
};

}  // namespace duckdb
