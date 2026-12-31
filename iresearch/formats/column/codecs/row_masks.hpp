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

#include "iresearch/formats/column/filter/executor.hpp"
#include "iresearch/formats/column/filter/masks.hpp"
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

enum class NullsIn : uint8_t { Nowhere, Values, RowSet, Elsewhere };

inline NullsIn TakeNullsIn(encoding::PartCursor& in) {
  auto nulls_in = static_cast<NullsIn>(in.ReadByte());
  if (nulls_in == NullsIn::Elsewhere) {
    in = in.Source();
    nulls_in = static_cast<NullsIn>(in.ReadByte());
  }
  encoding::CheckPart(nulls_in < NullsIn::Elsewhere);
  return nulls_in;
}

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
    return valid && (valid[row % encoding::kBlockRows / 64] >> row % 64 & 1) == 0;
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

inline constexpr size_t kMostPieces =
  STANDARD_VECTOR_SIZE / encoding::kBlockRows + 1;

inline bool AnySelected(const duckdb::SelectionVector& sel,
                        duckdb::idx_t sel_count, duckdb::idx_t& next,
                        const Piece& piece) {
  while (next < sel_count && sel.get_index(next) < piece.done) {
    ++next;
  }
  return next < sel_count && sel.get_index(next) < piece.done + piece.rows;
}

inline void KeepNulls(const uint64_t* valid, bool kept,
                      std::span<uint64_t, encoding::kMaskWords> mask) {
  const uint64_t nulls = kept ? ~uint64_t{0} : 0;
  for (size_t word = 0; word != mask.size(); ++word) {
    mask[word] = (mask[word] & valid[word]) | (nulls & ~valid[word]);
  }
}

inline void KeepSelected(const duckdb::ValidityMask& kept, duckdb::idx_t count,
                         duckdb::SelectionVector& sel,
                         duckdb::idx_t& sel_count) {
  if (sel_count == count) {
    sel_count = duckdb::MaskToSelection(kept.GetData(), count, sel);
    return;
  }
  duckdb::idx_t next = 0;
  for (duckdb::idx_t i = 0; i < sel_count; ++i) {
    const auto row = sel.get_index(i);
    sel.set_index(next, row);
    next += kept.RowIsValidUnsafe(row) ? 1 : 0;
  }
  sel_count = next;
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
