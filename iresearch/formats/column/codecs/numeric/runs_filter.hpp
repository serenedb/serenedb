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
#include <bit>
#include <cstdint>
#include <cstring>
#include <iterator>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs::numeric {

inline constexpr uint64_t kWalkedRunRows = 4;

template<typename R>
class RunsFilter {
  using T = R::Value;
  using idx_t = duckdb::idx_t;
  using sel_t = duckdb::sel_t;

  static constexpr uint32_t kRows = STANDARD_VECTOR_SIZE;
  static constexpr uint32_t kWords = kRows / 64;
  static constexpr uint32_t kFewRuns = 64;
  static constexpr uint32_t kRunBurst = 32;
  static constexpr idx_t kGallopRows = 16;
  static constexpr uint32_t kProbeWindows = 16;

  struct Pass {
    R& frames;
    duckdb::TableFilterState& filter_state;
    duckdb::Vector& result;
    T* out;
    sel_t* sel;
    duckdb::SelectionVector& selection;
    idx_t sel_count;
    uint64_t start;
    uint32_t count;
    bool every_row;
    bool projected;
  };

  struct Step {
    idx_t kept;
    idx_t next;
    bool all;
  };

 public:
  explicit RunsFilter(const duckdb::LogicalType& type)
    : _runs{type, reinterpret_cast<duckdb::data_ptr_t>(_values),
            std::size(_values)} {}

  bool Filter(R& frames, uint64_t start, idx_t count, bool projected,
              duckdb::Vector& result, duckdb::SelectionVector& sel,
              idx_t& sel_count, duckdb::TableFilterState& filter_state) {
    const bool every_row = sel_count == count;
    frames.Seek(start);
    if (frames.FrameEnd() <= start) {
      return false;
    }
    if (_rows_mode && (projected || !every_row)) {
      if (++_probe % kProbeWindows != 0 &&
          frames.FrameEnd() - frames.FrameBegin() <
            kWalkedRunRows * frames.RunCount()) {
        return false;
      }
      _rows_mode = false;
    }
    const Pass pass{
      .frames = frames,
      .filter_state = filter_state,
      .result = result,
      .out = duckdb::FlatVector::GetDataMutable<T>(result),
      .sel = sel.data(),
      .selection = sel,
      .sel_count = sel_count,
      .start = start,
      .count = static_cast<uint32_t>(count),
      .every_row = every_row,
      .projected = projected,
    };
    if (start + count <= frames.FrameEnd()) {
      const auto step = Part(pass, start, pass.count, 0, 0, true);
      sel_count = every_row && step.all ? count : step.kept;
      return true;
    }
    idx_t kept = 0;
    idx_t next = 0;
    uint32_t pending_from = 0;
    uint32_t pending = 0;
    bool all = true;
    for (uint64_t row = start; row < start + count;) {
      frames.Seek(row);
      const auto take = static_cast<uint32_t>(
        std::min<uint64_t>(start + count, frames.FrameEnd()) - row);
      const auto local = static_cast<uint32_t>(row - start);
      const auto step = Part(pass, row, take, kept + pending, next, false);
      if (every_row && step.all) {
        pending_from = pending == 0 ? local : pending_from;
        pending += take;
      } else {
        PutRows(pass.sel + kept, pending_from, pending);
        pending = 0;
        kept = step.kept;
        next = step.next;
        all = false;
      }
      row += take;
    }
    if (every_row && all) {
      sel_count = count;
      return true;
    }
    PutRows(pass.sel + kept, pending_from, pending);
    sel_count = kept + pending;
    return true;
  }

  uint32_t FilterMask(R& frames, uint64_t row, uint32_t rows,
                      duckdb::TableFilterState& filter_state,
                      uint32_t first_bit, uint64_t* mask) {
    auto runs = frames.RunsOf(row, rows);
    const auto* ends = frames.RunEnds() + runs.first;
    const auto skipped = static_cast<uint32_t>(row - frames.FrameBegin());
    if (runs.count > kRows) {
      runs.count = kRows;
      rows = ends[kRows - 1] - skipped;
    }
    const auto begin_of = [&](uint32_t run) {
      return first_bit +
             (run == 0 ? 0 : std::min(ends[run - 1] - skipped, rows));
    };
    Accept(frames, runs.first, runs.count, filter_state);
    const auto words = (first_bit + rows + 63) / 64;
    if (CountChanges(runs.count) > 2 * words) {
      RowMask(runs.count, ends, skipped, rows, first_bit, mask);
      return rows;
    }
    for (uint32_t w = 0; w * 64 < runs.count; ++w) {
      for (auto bits = _run_mask[w]; bits != 0; bits &= bits + (bits & -bits)) {
        const auto first = w * 64 + std::countr_zero(bits);
        const auto length = std::countr_one(bits >> first % 64);
        SetBitRange(mask, begin_of(first), begin_of(first + length));
      }
    }
    return rows;
  }

 private:
  uint32_t Accept(R& frames, uint32_t first, uint32_t n,
                  duckdb::TableFilterState& filter_state) {
    SDB_ASSERT(n <= kRows);
    frames.RunValues(first, n, _values);
    const auto padded = n >= 64 ? (n + 63) / 64 * 64 : n;
    std::fill(_values + n, _values + padded, _values[0]);
    return MaskOf(_runs, padded, n, _run_mask, filter_state);
  }

  IRS_FORCE_INLINE Step Part(const Pass& pass, uint64_t row, uint32_t rows,
                             idx_t kept, idx_t next, bool alone) {
    auto& frames = pass.frames;
    const auto runs = frames.RunsOf(row, rows);
    const auto n = runs.count;
    const auto pos0 = static_cast<uint32_t>(row - frames.FrameBegin());
    const auto pos1 = pos0 + rows;
    const auto first = static_cast<uint32_t>(row - pass.start);
    const auto* ends = frames.RunEnds() + runs.first;
    const auto end = pass.every_row ? idx_t{0}
                     : alone
                       ? pass.sel_count
                       : Seek(pass.sel, next, pass.sel_count, first + rows);
    const auto listed = end - next;
    if (!pass.every_row && listed == 0) {
      return {kept, end, false};
    }
    const bool dense = uint64_t{n} * kWalkedRunRows > rows;
    const bool guessed = dense && (pass.projected || !pass.every_row);
    const auto accepted = Accept(frames, runs.first, n, pass.filter_state);
    bool few = pass.every_row ? accepted <= kFewRuns
                              : uint64_t{accepted} * 64 <= 256 + listed;
    if (!few && !dense && accepted != n &&
        (pass.projected || !pass.every_row)) {
      few = PrefersWalk(pass, n, accepted, rows, listed);
    }
    if (guessed && !(few || accepted == 0 ||
                     (accepted == n && (pass.every_row || listed * 2 >= n)))) {
      _rows_mode = true;
    }
    if (!few && accepted != 0 && accepted != n && pass.projected &&
        (dense || !pass.every_row)) {
      return PerRow(pass, runs.first, row, rows, first, kept, next, end);
    }
    if (accepted == 0) {
      return {kept, pass.every_row ? next : end, false};
    }
    if (accepted == n) {
      if (pass.projected) {
        frames.CopyFrom(runs.first, row, rows, pass.out + first);
      }
      if (pass.every_row) {
        return {kept, next, true};
      }
      if (alone) {
        return {pass.sel_count, pass.sel_count, false};
      }
      return {Take(pass.sel, kept, next, end), end, false};
    }
    if (few) {
      return Walk(pass, n, ends, pos0, pos1, first, kept, next, end);
    }
    RowMask(n, ends, pos0, rows, 0, _row_mask);
    if (pass.projected) {
      frames.CopyFrom(runs.first, row, rows, pass.out + first);
    }
    if (pass.every_row) {
      kept += pass.selection.SelectMaskFrom(kept, _row_mask, rows, first);
      return {kept, next, false};
    }
    for (; next < end; ++next) {
      const auto at = pass.sel[next];
      const auto local = at - first;
      pass.sel[kept] = at;
      kept += (_row_mask[local / 64] >> (local % 64)) & 1;
    }
    return {kept, next, false};
  }

  IRS_FORCE_INLINE uint64_t CountChanges(uint32_t n) const noexcept {
    uint64_t changes = 0;
    uint64_t prev = 0;
    for (uint32_t w = 0; w * 64 < n; ++w) {
      const auto m = _run_mask[w];
      changes += static_cast<uint64_t>(std::popcount(m ^ ((m << 1) | prev)));
      prev = m >> 63;
    }
    return changes;
  }

  bool PrefersWalk(const Pass& pass, uint32_t n, uint32_t accepted,
                   uint32_t rows, idx_t listed) const {
    const auto changes = CountChanges(n);
    const uint64_t copy =
      pass.frames.ShortRuns()
        ? 120 * uint64_t{rows} + 500 * uint64_t{n}
        : (80 + 12 * sizeof(T)) * uint64_t{rows} + 1500 * uint64_t{n};
    if (pass.every_row) {
      return 10000 * uint64_t{accepted} <=
             1800 * changes + copy + 180 * uint64_t{rows};
    }
    const uint64_t rows_cost = pass.projected
                                 ? copy + 700 * listed
                                 : 35000 + 1800 * changes + 700 * listed;
    return 15000 * uint64_t{accepted} + 900 * listed <= rows_cost;
  }

  Step Walk(const Pass& pass, uint32_t n, const uint32_t* ends, uint32_t pos0,
            uint32_t pos1, uint32_t first, idx_t kept, idx_t next,
            idx_t end) const {
    auto* sel = pass.sel;
    auto* out = pass.out;
    const uint32_t burst_end =
      pass.count >= kRunBurst ? pass.count - kRunBurst + 1 : 0;
    uint32_t prev = 0;
    for (uint32_t w = 0; w < (n + 63) / 64; ++w) {
      for (auto bits = _run_mask[w]; bits != 0; bits &= bits - 1) {
        const auto j = w * 64 + static_cast<uint32_t>(std::countr_zero(bits));
        const auto b = (j == 0 ? pos0 : std::max(ends[j - 1], pos0)) - pos0;
        const auto e = std::min(ends[j], pos1) - pos0;
        const auto at = first + b;
        const auto length = e - b;
        const bool burst = at < burst_end;
        if (pass.projected) {
          if (burst) {
            BurstValues(out + at, length, _values[j]);
          } else {
            std::fill_n(out + at, length, _values[j]);
          }
        }
        if (pass.every_row) {
          if (burst) {
            BurstRows(sel + kept, at, length);
          } else {
            for (uint32_t i = 0; i < length; ++i) {
              sel[kept + i] = at + i;
            }
          }
          kept += length;
          continue;
        }
        if (b - prev < kGallopRows) {
          while (next < pass.sel_count && sel[next] < at) {
            ++next;
          }
        } else {
          next = Seek(sel, next, pass.sel_count, at);
        }
        if (length < kGallopRows) {
          for (; next < pass.sel_count && sel[next] < first + e; ++next) {
            sel[kept++] = sel[next];
          }
        } else {
          const auto to = Seek(sel, next, pass.sel_count, first + e);
          kept = Take(sel, kept, next, to);
          next = to;
        }
        prev = e;
      }
    }
    return {kept, pass.every_row ? next : end, false};
  }

  Step PerRow(const Pass& pass, uint32_t run, uint64_t row, uint32_t rows,
              uint32_t first, idx_t kept, idx_t next, idx_t end) {
    pass.frames.CopyFrom(run, row, rows, pass.out + first);
    if (pass.every_row) {
      duckdb::Vector values{
        pass.result.GetType(),
        reinterpret_cast<duckdb::data_ptr_t>(pass.out + first), rows};
      if (MaskOf(values, rows, rows, _row_mask, pass.filter_state) == rows) {
        return {kept, next, true};
      }
      kept += pass.selection.SelectMaskFrom(kept, _row_mask, rows, first);
      return {kept, next, false};
    }
    duckdb::SelectionVector part;
    part.Initialize(pass.sel + next, end - next);
    idx_t approved = end - next;
    pass.filter_state.executor->FilterSelection(part, pass.result, pass.count,
                                                approved);
    if (part.data() != pass.sel + kept) {
      std::memmove(pass.sel + kept, part.data(), approved * sizeof(sel_t));
    }
    return {kept + approved, end, false};
  }

  static uint32_t MaskOf(duckdb::Vector& values, uint32_t count, uint32_t valid,
                         uint64_t* mask,
                         duckdb::TableFilterState& filter_state) {
    const auto words = (count + 63) / 64;
    auto& executor = *filter_state.executor;
    if (executor.FiltersMasks()) {
      std::fill_n(mask, words, ~uint64_t{0});
      executor.FilterMask(values, count, mask);
    } else {
      duckdb::SelectionVector kept;
      idx_t approved = count;
      executor.FilterSelection(kept, values, count, approved);
      std::fill_n(mask, words, approved == count ? ~uint64_t{0} : 0);
      for (idx_t i = 0; approved != count && i < approved; ++i) {
        const auto j = kept.get_index(i);
        mask[j / 64] |= uint64_t{1} << (j % 64);
      }
    }
    const auto valid_words = (valid + 63) / 64;
    if (valid % 64 != 0) {
      mask[valid_words - 1] &= (uint64_t{1} << (valid % 64)) - 1;
    }
    uint32_t passed = 0;
    for (uint32_t w = 0; w < valid_words; ++w) {
      passed += static_cast<uint32_t>(std::popcount(mask[w]));
    }
    return passed;
  }

  IRS_FORCE_INLINE void RowMask(uint32_t n, const uint32_t* ends, uint32_t pos0,
                                uint32_t rows, uint32_t first_bit,
                                uint64_t* mask) {
    const auto words = (first_bit + rows + 63) / 64;
    alignas(64) uint8_t marks[kMostWords * 64];
    std::memset(marks, 0, size_t{words} * 64);
    const auto run_words = (n + 63) / 64;
    uint64_t prev = 0;
    for (uint32_t w = 0; w < run_words; ++w) {
      const auto m = _run_mask[w];
      auto changes = m ^ ((m << 1) | prev);
      prev = m >> 63;
      if (w + 1 == run_words && n % 64 != 0) {
        changes &= (uint64_t{1} << (n % 64)) - 1;
      }
      for (; changes != 0; changes &= changes - 1) {
        const auto j =
          w * 64 + static_cast<uint32_t>(std::countr_zero(changes));
        marks[first_bit + (j == 0 ? 0 : ends[j - 1] - pos0)] = 0xFF;
      }
    }
    uint64_t carry = 0;
    for (uint32_t w = 0; w < words; ++w) {
      const auto row_mask =
        simd::PrefixXor(WordOfMarks(marks + size_t{w} * 64)) ^ carry;
      mask[w] = row_mask;
      carry = 0 - (row_mask >> 63);
    }
  }

  static idx_t Seek(const sel_t* sel, idx_t from, idx_t to, sel_t bound) {
    if (from == to || sel[from] >= bound) {
      return from;
    }
    idx_t lo = from;
    idx_t step = 1;
    while (lo + step < to && sel[lo + step] < bound) {
      lo += step;
      step *= 2;
    }
    const auto hi = std::min(lo + step, to);
    return static_cast<idx_t>(std::lower_bound(sel + lo + 1, sel + hi, bound) -
                              sel);
  }

  static idx_t Take(sel_t* sel, idx_t kept, idx_t from, idx_t to) {
    const auto count = to - from;
    if (kept != from) {
      std::memmove(sel + kept, sel + from, count * sizeof(sel_t));
    }
    return kept + count;
  }

  static void PutRows(sel_t* sel, uint32_t first, uint32_t length) {
    using Lanes = simd::Vec<uint32_t, 8>;
    auto rows = Lanes{0, 1, 2, 3, 4, 5, 6, 7} + first;
    uint32_t i = 0;
    for (; i + 8 <= length; i += 8) {
      simd::Store(sel + i, rows);
      rows += 8;
    }
    for (; i < length; ++i) {
      sel[i] = first + i;
    }
  }

  static void BurstRows(sel_t* sel, uint32_t first, uint32_t length) {
    using Lanes = simd::Vec<uint32_t, 8>;
    auto rows = Lanes{0, 1, 2, 3, 4, 5, 6, 7} + first;
    for (uint32_t i = 0; i < kRunBurst; i += 8) {
      simd::Store(sel + i, rows);
      rows += 8;
    }
    if (length > kRunBurst) [[unlikely]] {
      for (uint32_t i = kRunBurst; i < length; ++i) {
        sel[i] = first + i;
      }
    }
  }

  static void BurstValues(T* out, uint32_t length, T value) {
    for (uint32_t i = 0; i < kRunBurst; ++i) {
      out[i] = value;
    }
    if (length > kRunBurst) [[unlikely]] {
      std::fill(out + kRunBurst, out + length, value);
    }
  }

  T _values[kRows + 64];
  duckdb::Vector _runs;
  uint64_t _run_mask[kWords + 1];
  uint64_t _row_mask[kWords];
  uint32_t _probe = 0;
  bool _rows_mode = false;
};

}  // namespace irs::codecs::numeric
