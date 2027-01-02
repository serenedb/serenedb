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
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/masks.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/row_set.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

struct Piece {
  uint64_t block = 0;
  duckdb::idx_t at = 0;
  duckdb::idx_t rows = 0;
  duckdb::idx_t done = 0;
};

template<typename F>
IRS_FORCE_INLINE void ForEachPiece(uint64_t first, duckdb::idx_t count, F&& f) {
  using encoding::kBlockRows;
  for (duckdb::idx_t done = 0; done < count;) {
    const auto at = static_cast<duckdb::idx_t>((first + done) % kBlockRows);
    const auto rows = std::min<duckdb::idx_t>(count - done, kBlockRows - at);
    f(Piece{(first + done) / kBlockRows, at, rows, done});
    done += rows;
  }
}

template<typename F>
IRS_FORCE_INLINE void ForEachValid(const uint64_t* valid, const Piece& piece,
                                   F&& f) {
  for (duckdb::idx_t i = 0; i < piece.rows; i += 64) {
    const auto at = piece.at + i;
    const auto shift = at % 64;
    uint64_t some = valid[at / 64] >> shift;
    if (shift != 0 && at / 64 + 1 != encoding::kMaskWords) {
      some |= valid[at / 64 + 1] << (64 - shift);
    }
    const auto left = piece.rows - i;
    if (left < 64) {
      some &= (uint64_t{1} << left) - 1;
    }
    if (some == ~uint64_t{0}) {
      for (duckdb::idx_t row = i; row != i + 64; ++row) {
        f(row);
      }
      continue;
    }
    ForEachSetBit(some, [&](uint32_t bit) IRS_FORCE_INLINE { f(i + bit); });
  }
}

enum class RowOrder : uint8_t {
  Any,
  Ascending,
};

template<typename RowOf, typename F>
IRS_FORCE_INLINE void ForEachBlockOf(duckdb::idx_t count, RowOf&& row_of,
                                     F&& f) {
  using encoding::kBlockRows;
  for (duckdb::idx_t i = 0; i < count;) {
    const uint64_t block = row_of(i) / kBlockRows;
    const auto most = std::min<duckdb::idx_t>(count, i + kBlockRows);
    auto end = i + 1;
    while (end != most && row_of(end) / kBlockRows == block) {
      ++end;
    }
    f(block, i, end);
    i = end;
  }
}

template<typename RowOf>
IRS_FORCE_INLINE duckdb::idx_t EndOfBlock(duckdb::idx_t from,
                                          duckdb::idx_t count, uint64_t next,
                                          RowOf&& row_of) {
  constexpr duckdb::idx_t kFirstStep = 8;
  auto low = from + 1;
  if (low == count || row_of(low) >= next) {
    return low;
  }
  auto step = kFirstStep;
  while (low + step < count && row_of(low + step) < next) {
    low += step;
    step *= 2;
  }
  auto size = std::min(step, count - low);
  while (size > 1) {
    const auto half = size / 2;
    low += row_of(low + half) < next ? half : 0;
    size -= half;
  }
  return low + 1;
}

template<typename RowOf, typename F>
IRS_FORCE_INLINE void ForEachBlockInOrder(duckdb::idx_t count, RowOf&& row_of,
                                          F&& f) {
  using encoding::kBlockRows;
  for (duckdb::idx_t i = 0; i < count;) {
    const uint64_t block = row_of(i) / kBlockRows;
    const auto end = EndOfBlock(i, count, (block + 1) * kBlockRows, row_of);
    SDB_ASSERT(row_of(end - 1) / kBlockRows == block);
    f(block, i, end);
    i = end;
  }
}

template<typename Ahead, typename RowOf, typename F>
IRS_FORCE_INLINE void ForEachBlockAhead(duckdb::idx_t count, RowOf&& row_of,
                                        Ahead&& ahead, F&& f) {
  constexpr duckdb::idx_t kBlocksAhead = 8;
  duckdb::idx_t next = 0;
  duckdb::idx_t known = 0;
  duckdb::idx_t done = 0;
  uint64_t last = ~uint64_t{0};
  ForEachBlockOf(
    count, row_of, [&](uint64_t block, duckdb::idx_t from, duckdb::idx_t end) {
      for (; next != count && known < done + kBlocksAhead; ++next) {
        const uint64_t row = row_of(next);
        if (row / encoding::kBlockRows != last) {
          last = row / encoding::kBlockRows;
          ahead(last, row % encoding::kBlockRows);
          ++known;
        }
      }
      f(block, from, end);
      ++done;
    });
}

template<typename RowOf, typename ToOf>
IRS_FORCE_INLINE void PickNulls(const uint64_t* valid, duckdb::idx_t from,
                                duckdb::idx_t end, RowOf&& row_of, ToOf&& to_of,
                                duckdb::ValidityMask& out) {
  using encoding::kBlockRows;
  std::array<uint32_t, kBlockRows> nulls;
  SDB_ASSERT(end - from <= nulls.size());
  size_t count = 0;
  for (auto i = from; i != end; ++i) {
    const auto at = row_of(i) % kBlockRows;
    nulls[count] = static_cast<uint32_t>(to_of(i));
    count += ~(valid[at / 64] >> at % 64) & 1;
  }
  for (size_t i = 0; i != count; ++i) {
    out.SetInvalid(nulls[i]);
  }
}

inline uint64_t CountIn(const uint64_t* mask, const Piece& piece) noexcept {
  uint64_t count = 0;
  const auto end = piece.at + piece.rows;
  for (auto from = piece.at; from != end;) {
    const auto to = std::min<duckdb::idx_t>(end, (from / 64 + 1) * 64);
    count += static_cast<uint64_t>(
      std::popcount(mask[from / 64] >> from % 64 & LowBits(to - from)));
    from = to;
  }
  return count;
}

enum class NullsIn : uint8_t {
  Nowhere,
  Values,
  RowSet,
  Elsewhere,
};

struct PartHead {
  static PartHead Take(encoding::PartCursor& in) {
    auto head = From(in.ReadByte());
    if (head.nulls == NullsIn::Elsewhere) {
      in = in.Source();
      head = From(in.ReadByte());
    }
    encoding::CheckPart(head.nulls < NullsIn::Elsewhere);
    return head;
  }

  static PartHead From(byte_type byte) noexcept {
    return {
      .nulls = static_cast<NullsIn>(byte & 3),
      .bounds = (byte & 4) != 0,
      .dictionary = (byte & 8) != 0,
    };
  }

  byte_type Byte() const noexcept {
    return static_cast<byte_type>(static_cast<unsigned>(nulls) |
                                  (bounds ? 4 : 0) | (dictionary ? 8 : 0));
  }

  NullsIn nulls = NullsIn::Nowhere;
  bool bounds = false;
  bool dictionary = false;
};

class RowNulls {
 public:
  void Open(NullsIn in, encoding::NullSource* values, encoding::PartCursor& at,
            uint64_t rows) {
    _in = in;
    _values = values;
    if (_in == NullsIn::RowSet) {
      _rows.Open(at, rows);
    }
  }

  bool Any() const noexcept { return _in != NullsIn::Nowhere; }

  bool Apart() const noexcept { return _in == NullsIn::RowSet; }

  size_t Size() const noexcept { return Apart() ? _rows->Size() : 0; }

  size_t Before(uint64_t row) const noexcept {
    return Apart() ? _rows->Rank(row) : 0;
  }

  size_t BeforeBlock(uint64_t block) noexcept {
    return Apart() ? _rows.At(block).before : 0;
  }

  const uint64_t* Valid(uint64_t block) {
    if (_in == NullsIn::Nowhere) {
      return nullptr;
    }
    auto& kept = _kept[block % _kept.size()];
    if (block != kept.block) {
      kept.some = Find(block, kept.valid.data());
      kept.block = block;
    }
    return kept.some ? kept.valid.data() : nullptr;
  }

  bool IsNull(uint64_t row) {
    const auto* const valid = Valid(row / encoding::kBlockRows);
    return valid &&
           (valid[row % encoding::kBlockRows / 64] >> row % 64 & 1) == 0;
  }

  void ReadValidity(uint64_t first, duckdb::idx_t count, duckdb::Vector& result,
                    duckdb::idx_t offset) {
    if (_in == NullsIn::Nowhere) {
      return;
    }
    ForEachPiece(first, count, [&](const Piece& piece) {
      if (Valid(piece.block)) {
        CopyValidity(piece, result, offset);
      }
    });
  }

  void CopyValidity(const Piece& piece, duckdb::Vector& result,
                    duckdb::idx_t offset) {
    auto& kept = _kept[piece.block % _kept.size()];
    SDB_ASSERT(kept.block == piece.block && kept.some);
    duckdb::FlatVector::ValidityMutable(result).SliceInPlace(
      duckdb::ValidityMask{kept.valid.data(), encoding::kBlockRows},
      offset + piece.done, piece.at, piece.rows);
  }

 private:
  static constexpr uint64_t kNone = ~uint64_t{0};

  struct Kept {
    uint64_t block = kNone;
    bool some = false;
    std::array<uint64_t, encoding::kMaskWords> valid;
  };

  bool Find(uint64_t block, uint64_t* valid) {
    if (_in == NullsIn::Values) {
      _values->Nulls(block, valid);
    } else {
      const auto& place = _rows.At(block);
      if (place.count == 0) {
        return false;
      }
      _rows->Mask(block, place, valid);
    }
    for (size_t word = 0; word != encoding::kMaskWords; ++word) {
      valid[word] = ~valid[word];
    }
    return true;
  }

  NullsIn _in = NullsIn::Nowhere;
  encoding::NullSource* _values = nullptr;
  encoding::RowSetWalk _rows;
  std::array<Kept, 2> _kept;
};

inline uint64_t RowsAtThisRate(const ColumnSegment& segment,
                               const ColumnScanState& state, duckdb::idx_t rows,
                               duckdb::idx_t count) {
  const uint64_t left = segment.count - state.GetPositionInSegment();
  return left * rows / count;
}

inline constexpr duckdb::idx_t kFewShare = 16;

constexpr bool AreFew(duckdb::idx_t rows, duckdb::idx_t count) noexcept {
  return rows * kFewShare <= count;
}

inline constexpr size_t kMostPieces =
  STANDARD_VECTOR_SIZE / encoding::kBlockRows + 1;

inline bool AnySelected(const duckdb::SelectionVector& sel,
                        duckdb::idx_t sel_count, duckdb::idx_t& next,
                        const Piece& piece) {
  const auto* const rows = sel.data();
  next = static_cast<duckdb::idx_t>(
    std::lower_bound(rows + next, rows + sel_count, piece.done) - rows);
  return next < sel_count && rows[next] < piece.done + piece.rows;
}

template<typename U>
struct GivenRuns {
  static constexpr uint64_t kNone = ~uint64_t{0};

  uint64_t block = kNone;
  encoding::KeptRuns<U> kept;
};

template<typename U>
duckdb::idx_t GiveRuns(const encoding::KeptRuns<U>& runs, const Piece& piece,
                       duckdb::idx_t count, duckdb::sel_t* rows,
                       duckdb::idx_t kept, U* out) noexcept {
  constexpr duckdb::idx_t kStep = 16;
  using Rows = simd::Vec<duckdb::sel_t, kStep>;
  using Values = simd::Vec<U, kStep>;
  constexpr Rows kSteps{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
  for (size_t i = 0; i != runs.size; ++i) {
    const auto from = std::max<duckdb::idx_t>(runs.begin[i], piece.at);
    const auto to = std::min<duckdb::idx_t>(runs.end[i], piece.at + piece.rows);
    if (from >= to) {
      continue;
    }
    const auto size = to - from;
    const auto row = piece.done + (from - piece.at);
    const auto value = runs.values[i];
    duckdb::idx_t done = 0;
    const Rows places = kSteps + static_cast<duckdb::sel_t>(row);
    const Values values = Values{} + value;
    for (; done < size && row + done + kStep <= count; done += kStep) {
      simd::Store(rows + kept + done,
                  places + static_cast<duckdb::sel_t>(done));
      simd::Store(out + row + done, values);
    }
    for (; done < size; ++done) {
      rows[kept + done] = static_cast<duckdb::sel_t>(row + done);
      out[row + done] = value;
    }
    kept += size;
  }
  return kept;
}

struct BlockVerdicts {
  static constexpr uint64_t kNone = ~uint64_t{0};

  uint64_t block = kNone;
  std::array<uint64_t, encoding::kMaskWords + 1> mask{};
};

template<size_t kWords>
IRS_FORCE_INLINE duckdb::idx_t KeepMarked(duckdb::sel_t* rows,
                                          duckdb::idx_t from, duckdb::idx_t to,
                                          duckdb::idx_t kept, uint32_t shift,
                                          const uint64_t* mask) noexcept {
  const auto keep = [&](duckdb::idx_t end) IRS_FORCE_INLINE {
    for (; from != end; ++from) {
      const auto row = rows[from];
      const uint32_t at = row + shift;
      rows[kept] = row;
      kept += mask[at / 64] >> at % 64 & 1;
    }
  };
  if constexpr (simd::kNativeMoveMask) {
    constexpr uint32_t kLanes = 8;
    constexpr uint32_t kLastWords = 2 * kWords - kLanes;
    const auto* const halves = reinterpret_cast<const byte_type*>(mask);
    while (from + kLanes <= to) {
      const auto word = std::min((rows[from] + shift) / 32, kLastWords);
      if ((rows[from + kLanes - 1] + shift) / 32 - word >= kLanes) {
        keep(from + kLanes);
        continue;
      }
      const auto some = simd::Load<simd::U32x8>(rows + from);
      const auto at = some + shift;
      const auto near = simd::Load<simd::U32x8>(halves + word * 4);
      const auto bits = simd::Permute(near, at / 32 - word) >> at % 32 & 1;
      kept += CompressStore(rows + kept, some, simd::MoveMask(bits != 0));
      from += kLanes;
    }
  }
  keep(to);
  return kept;
}

class RowKeeper {
 public:
  RowKeeper(duckdb::idx_t count, duckdb::SelectionVector& sel,
            duckdb::idx_t& sel_count)
    : _sel{sel},
      _sel_count{sel_count},
      _count{count},
      _every{sel_count == count} {
    if (_every) {
      _words.fill(0);
    }
  }

  bool Wants(const Piece& piece) const {
    return _every || (_next != _sel_count &&
                      _sel.get_index(_next) < piece.done + piece.rows);
  }

  template<size_t kWords = encoding::kMaskWords>
  bool Keep(const Piece& piece, uint64_t* mask) {
    if (_every) {
      const duckdb::ValidityMask kept{mask, STANDARD_VECTOR_SIZE};
      if (kept.CountValid(piece.at, piece.at + piece.rows) == 0) {
        return false;
      }
      duckdb::ValidityMask{_words.data(), STANDARD_VECTOR_SIZE}.SliceInPlace(
        kept, piece.done, piece.at, piece.rows);
      return true;
    }
    auto* const rows = _sel.data();
    const auto size = _sel_count;
    const auto end = piece.done + piece.rows;
    const auto next = static_cast<duckdb::idx_t>(
      std::lower_bound(rows + _next, rows + size, end) - rows);
    const auto before = _kept;
    _kept =
      KeepMarked<kWords>(rows, _next, next, _kept,
                         static_cast<uint32_t>(piece.at - piece.done), mask);
    _next = next;
    return _kept != before;
  }

  void Finish() {
    _sel_count =
      _every ? duckdb::MaskToSelection(_words.data(), _count, _sel) : _kept;
  }

 private:
  duckdb::SelectionVector& _sel;
  duckdb::idx_t& _sel_count;
  duckdb::idx_t _count;
  duckdb::idx_t _next = 0;
  duckdb::idx_t _kept = 0;
  bool _every;
  std::array<uint64_t, duckdb::MASK_WORDS> _words;
};

inline void KeepNulls(const uint64_t* valid, bool kept,
                      std::span<uint64_t, encoding::kMaskWords> mask) {
  const uint64_t nulls = kept ? ~uint64_t{0} : 0;
  for (size_t word = 0; word != mask.size(); ++word) {
    mask[word] = (mask[word] & valid[word]) | (nulls & ~valid[word]);
  }
}

inline bool KeepsNull(duckdb::FilterExecutor& executor,
                      const duckdb::LogicalType& type) {
  duckdb::Vector null{type, duckdb::idx_t{1}};
  duckdb::FlatVector::SetNull(null, 0, true);
  duckdb::FlatVector::SetSize(null, 1);
  duckdb::SelectionVector accepted;
  duckdb::idx_t kept = 1;
  executor.FilterSelection(accepted, null, 1, kept);
  return kept != 0;
}

inline void KeepValues(duckdb::FilterExecutor& executor, duckdb::Vector& values,
                       duckdb::idx_t rows, uint64_t* mask) {
  const auto words = duckdb::ValidityMask::EntryCount(rows);
  std::fill_n(mask, words, ~uint64_t{0});
  if (executor.FiltersMasks()) {
    executor.FilterMask(values, rows, mask);
    return;
  }
  duckdb::SelectionVector accepted;
  duckdb::idx_t kept = rows;
  executor.FilterSelection(accepted, values, rows, kept);
  if (kept == rows) {
    return;
  }
  std::fill_n(mask, words, 0);
  for (duckdb::idx_t i = 0; i < kept; ++i) {
    const auto row = accepted.get_index(i);
    mask[row / 64] |= uint64_t{1} << row % 64;
  }
}

}  // namespace irs::codecs
