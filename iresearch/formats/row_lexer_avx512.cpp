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

#include <bit>
#include <cstring>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/number_text.hpp"
#include "iresearch/formats/row_lexer.hpp"

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__)) && \
  !defined(_MSC_VER)

#include <immintrin.h>

DUCKDB_AVX512_REGION_BEGIN

#define DUCKDB_ROW_RUN_BMI2 1
#include "iresearch/formats/row_run.hpp"

namespace duckdb {
namespace {

struct Avx512RunSimd {
  struct Vector {
    Vector() : bytes(_mm512_setzero_si512()) {}
    explicit Vector(const char* block) : bytes(_mm512_loadu_si512(block)) {}

    uint64_t Equal(char byte) const {
      return _mm512_cmpeq_epi8_mask(bytes, _mm512_set1_epi8(byte));
    }
    template<typename... BYTES>
    bool ContainsAny(BYTES... needles) const {
      return (Equal(needles) | ...) != 0;
    }
    void Merge(const Vector& other) {
      bytes = _mm512_or_si512(bytes, other.bytes);
    }
    bool HasNonAscii() const { return _mm512_movepi8_mask(bytes) != 0; }

    __m512i bytes;
  };

  static uint64_t PrefixXor(uint64_t bits) {
    return static_cast<uint64_t>(_mm_cvtsi128_si64(_mm_clmulepi64_si128(
      _mm_set_epi64x(0, static_cast<int64_t>(bits)), _mm_set1_epi8(-1), 0)));
  }

  static __m512i Top(uint64_t bit) {
    return _mm512_set_epi64(static_cast<int64_t>(bit << 63), 0, 0, 0, 0, 0, 0,
                            0);
  }

  static uint64_t JoinMasks(const __mmask8 (&masks)[8]) {
    const __mmask32 low = _mm512_kunpackw(_mm512_kunpackb(masks[3], masks[2]),
                                          _mm512_kunpackb(masks[1], masks[0]));
    const __mmask32 high = _mm512_kunpackw(_mm512_kunpackb(masks[7], masks[6]),
                                           _mm512_kunpackb(masks[5], masks[4]));
    return _cvtmask64_u64(_mm512_kunpackd(high, low));
  }

  static __m512i After(__m512i masks, __m512i previous) {
    return _mm512_shldi_epi64(masks, _mm512_alignr_epi64(masks, previous, 7),
                              1);
  }

  template<int LANES>
  static __m512i ShiftLanes(__m512i values, __m512i fill) {
    return _mm512_alignr_epi64(values, fill, 8 - LANES);
  }

  static __m512i LastLane(__m512i values) {
    return _mm512_permutexvar_epi64(_mm512_set1_epi64(7), values);
  }

  template<bool STRICT_ROWS>
  static bool Consume(const RowRunArgs& a,
                      const uint64_t (*block_masks)[ROW_RUN_BATCH],
                      RowRunSteps& steps) {
    static constexpr idx_t GROUPS = ROW_RUN_BATCH / 8;
    const bool merged = STRICT_ROWS || a.merge_lines;
    const bool check = STRICT_ROWS || a.check_arity;
    const __m512i zero = _mm512_setzero_si512();
    const __m512i none = _mm512_set1_epi64(INT64_MIN);
    const __m512i one = _mm512_set1_epi64(1);
    const __m512i columns = _mm512_set1_epi64(static_cast<int64_t>(a.columns));
    const __m512i delimiters_per_row =
      _mm512_set1_epi64(static_cast<int64_t>(a.columns) - 1);
    __m512i previous_terms = Top(steps.after_term);
    __m512i delimiters_before = zero;
    __m512i last_origin = _mm512_set1_epi64(-static_cast<int64_t>(steps.phase));
    __m512i rows = zero;
    __m512i lines = zero;
    for (idx_t group = 0; group < GROUPS; group++) {
      const __m512i terms = _mm512_load_si512(block_masks[0] + 8 * group);
      const __m512i delims = _mm512_load_si512(block_masks[1] + 8 * group);
      const __m512i row_ends =
        merged ? _mm512_andnot_si512(After(terms, previous_terms), terms)
               : terms;
      const __m512i row_counts = _mm512_popcnt_epi64(row_ends);
      rows = _mm512_add_epi64(rows, row_counts);
      lines = _mm512_add_epi64(lines, _mm512_popcnt_epi64(terms));
      previous_terms = terms;
      if (!check) {
        continue;
      }
      if (_mm512_cmpgt_epu64_mask(row_counts, one)) {
        return false;
      }
      const __m512i delimiter_counts = _mm512_popcnt_epi64(delims);
      __m512i through = delimiter_counts;
      through = _mm512_add_epi64(through, ShiftLanes<1>(through, zero));
      through = _mm512_add_epi64(through, ShiftLanes<2>(through, zero));
      through = _mm512_add_epi64(through, ShiftLanes<4>(through, zero));
      through = _mm512_add_epi64(through, delimiters_before);
      const __mmask8 ends = _mm512_test_epi64_mask(row_ends, row_ends);
      const __m512i in_row = _mm512_popcnt_epi64(
        _mm512_and_si512(delims, _mm512_sub_epi64(row_ends, one)));
      const __m512i origin = _mm512_mask_add_epi64(
        none, ends, _mm512_sub_epi64(through, delimiter_counts), in_row);
      __m512i origins = origin;
      origins = _mm512_max_epi64(origins, ShiftLanes<1>(origins, none));
      origins = _mm512_max_epi64(origins, ShiftLanes<2>(origins, none));
      origins = _mm512_max_epi64(origins, ShiftLanes<4>(origins, none));
      origins = _mm512_max_epi64(origins, last_origin);
      const __m512i previous_origins = ShiftLanes<1>(origins, last_origin);
      const __mmask8 wrong_rows = _mm512_mask_cmpneq_epi64_mask(
        ends, _mm512_sub_epi64(origin, previous_origins), delimiters_per_row);
      const __mmask8 too_many =
        _mm512_cmpge_epi64_mask(_mm512_sub_epi64(through, origins), columns);
      if (wrong_rows | too_many) {
        return false;
      }
      delimiters_before = LastLane(through);
      last_origin = LastLane(origins);
    }
    if (check) {
      steps.phase = static_cast<idx_t>(_mm_cvtsi128_si64(_mm512_castsi512_si128(
        _mm512_sub_epi64(delimiters_before, last_origin))));
    }
    steps.rows += static_cast<idx_t>(_mm512_reduce_add_epi64(rows));
    steps.lines += static_cast<idx_t>(_mm512_reduce_add_epi64(lines));
    steps.after_term = block_masks[0][ROW_RUN_BATCH - 1] >> (ROW_RUN_BLOCK - 1);
    steps.after_delimiter =
      block_masks[1][ROW_RUN_BATCH - 1] >> (ROW_RUN_BLOCK - 1);
    return true;
  }

  struct QuoteScan {
    void Note(const Vector& vector, char quote, uint64_t* masks, idx_t block) {
      const __mmask64 mask =
        _mm512_cmpeq_epi8_mask(vector.bytes, _mm512_set1_epi8(quote));
      _store_mask64(reinterpret_cast<__mmask64*>(masks + block), mask);
      found = _kor_mask64(found, mask);
    }
    bool Any() const { return !_kortestz_mask64_u8(found, found); }
    void Load(const char* batch, idx_t blocks, char quote, uint64_t* masks) {}
    idx_t Fix(uint64_t* terms, uint64_t* delims, uint64_t* quotes, idx_t blocks,
              uint64_t in_quotes, uint64_t after_closer, uint64_t after_term,
              uint64_t after_delimiter, uint64_t& carries) const {
      static constexpr idx_t GROUPS = ROW_RUN_BATCH / 8;
      for (idx_t block = blocks; block < ROW_RUN_BATCH; block++) {
        terms[block] = 0;
        delims[block] = 0;
        quotes[block] = 0;
      }
      const __m512i ones = _mm512_set1_epi64(-1);
      __m512i local[GROUPS];
      __mmask8 parities[GROUPS];
      for (idx_t group = 0; group < GROUPS; group++) {
        const __m512i quote = _mm512_load_si512(quotes + 8 * group);
        local[group] =
          _mm512_unpacklo_epi64(_mm512_clmulepi64_epi128(quote, ones, 0x00),
                                _mm512_clmulepi64_epi128(quote, ones, 0x01));
        parities[group] = _mm512_movepi64_mask(local[group]);
      }
      carries =
        (PrefixXor(JoinMasks(parities)) << 1) ^ (uint64_t(0) - in_quotes);
      __m512i previous_bounds = Top(after_term | after_delimiter);
      __m512i previous_closers = Top(after_closer);
      __mmask8 wrong_blocks[GROUPS];
      for (idx_t group = 0; group < GROUPS; group++) {
        const __m512i quote = _mm512_load_si512(quotes + 8 * group);
        const __m512i line_feed = _mm512_load_si512(terms + 8 * group);
        const __m512i delimiter = _mm512_load_si512(delims + 8 * group);
        const __m512i in = _mm512_mask_xor_epi64(
          local[group], static_cast<__mmask8>(carries >> (8 * group)),
          local[group], ones);
        const __m512i bounds = _mm512_or_si512(line_feed, delimiter);
        const __m512i closers = _mm512_andnot_si512(in, quote);
        const __m512i misplaced_openers = _mm512_ternarylogic_epi64(
          quote, in, After(bounds, previous_bounds), 0x40);
        const __m512i wrong = _mm512_ternarylogic_epi64(
          misplaced_openers, After(closers, previous_closers), bounds, 0xF4);
        wrong_blocks[group] = _mm512_test_epi64_mask(wrong, wrong);
        _mm512_store_si512(terms + 8 * group,
                           _mm512_andnot_si512(in, line_feed));
        _mm512_store_si512(delims + 8 * group,
                           _mm512_andnot_si512(in, delimiter));
        previous_bounds = bounds;
        previous_closers = closers;
      }
      const uint64_t misplaced = JoinMasks(wrong_blocks) & BitsBelow(blocks);
      return misplaced ? static_cast<idx_t>(std::countr_zero(misplaced))
                       : blocks;
    }

    __mmask64 found = 0;
  };
};

}  // namespace

template<bool EXTRACT, bool STRICT_ROWS, bool QUOTES, bool ESCAPE, bool SHAPE>
void RowRunAvx512(const RowRunArgs& args, RowRunState& state) {
  RowRunBlocks<Avx512RunSimd, EXTRACT, STRICT_ROWS, QUOTES, ESCAPE, SHAPE>(
    args, state);
}

template void RowRunAvx512<false, true, true, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<false, true, false, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<false, false, true, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<false, false, false, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<false, false, false, true, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<true, true, true, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<true, true, false, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<true, false, true, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<true, false, false, false, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<true, false, false, true, false>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<false, false, true, false, true>(
  const RowRunArgs& args, RowRunState& state);
template void RowRunAvx512<false, false, false, false, true>(
  const RowRunArgs& args, RowRunState& state);

}  // namespace duckdb

DUCKDB_AVX512_REGION_END

#endif
