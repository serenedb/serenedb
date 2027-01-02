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

#include "iresearch/utils/encoding/numbers.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/prefix_sum.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/expand_runs.hpp"
#include "iresearch/utils/encoding/kept_entries.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/encoding/pivot_tree.hpp"
#include "iresearch/utils/encoding/range_mask.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kLaneBytes = kBlockRows / 8;
inline constexpr size_t kMostPicked = 8;
inline constexpr size_t kMostAhead = 2048;

template<unsigned kLog2>
using WordOf = std::conditional_t<
  kLog2 == 0, uint8_t,
  std::conditional_t<kLog2 == 1, uint16_t,
                     std::conditional_t<kLog2 == 2, uint32_t, uint64_t>>>;

template<typename U, typename F>
IRS_FORCE_INLINE decltype(auto) WithWord(unsigned log2, F&& f) {
  if (log2 == 0) {
    return f.template operator()<uint8_t>();
  }
  if constexpr (sizeof(U) >= 2) {
    if (log2 == 1) {
      return f.template operator()<uint16_t>();
    }
  }
  if constexpr (sizeof(U) >= 4) {
    if (log2 == 2) {
      return f.template operator()<uint32_t>();
    }
  }
  if constexpr (sizeof(U) == 8) {
    return f.template operator()<uint64_t>();
  }
  PartErrors::Throw("its numbers are wider than their type");
}

void ClearFrom(size_t rows, uint64_t* mask) noexcept {
  if (rows != kBlockRows) {
    mask[rows / 64] &= (uint64_t{1} << rows % 64) - 1;
    std::fill(mask + rows / 64 + 1, mask + kMaskWords, 0);
  }
}

void MarkRows(size_t from, size_t to, uint64_t* mask) noexcept {
  while (from < to) {
    const size_t end = std::min(to, from / 64 * 64 + 64);
    mask[from / 64] |= ~uint64_t{0} >> (64 - (end - from)) << from % 64;
    from = end;
  }
}

bool KeepAlike(size_t values, uint64_t* kept, size_t rows,
               uint64_t* mask) noexcept {
  if (values % 64 != 0) {
    kept[values / 64] &= (uint64_t{1} << values % 64) - 1;
  }
  size_t count = 0;
  for (size_t word = 0; word * 64 < values; ++word) {
    count += static_cast<size_t>(std::popcount(kept[word]));
  }
  if (count != 0 && count != values) {
    return false;
  }
  std::fill_n(mask, kMaskWords, count == 0 ? 0 : ~uint64_t{0});
  ClearFrom(rows, mask);
  return true;
}

void PutVerdicts(const uint16_t* rows, size_t count, const uint64_t* kept,
                 size_t first, uint64_t* mask) noexcept {
  for (size_t i = 0; i != count; ++i) {
    const size_t at = first + i;
    const uint64_t bit = uint64_t{1} << rows[i] % 64;
    auto& word = mask[rows[i] / 64];
    word = (kept[at / 64] >> at % 64 & 1) != 0 ? word | bit : word & ~bit;
  }
}

void PutVerdicts(const uint64_t* places, const uint64_t* kept,
                 uint64_t* mask) noexcept {
  size_t taken = 0;
  for (size_t word = 0; word != kMaskWords; ++word) {
    const uint64_t at = places[word];
    const auto* const from = kept + taken / 64;
    const size_t bit = taken % 64;
    const uint64_t bits = from[0] >> bit | from[1] << 1 << (63 - bit);
    mask[word] = (mask[word] & ~at) | DepositBits(bits, at);
    taken += static_cast<size_t>(std::popcount(at));
  }
}

#if defined(__x86_64__)
template<typename U>
IRS_TARGET_AVX512_VBMI2 void PutAtWide(const uint64_t* places, const U* values,
                                       size_t words, U* out) noexcept {
  constexpr size_t kLanes = 64 / sizeof(U);
  for (size_t at = 0; at != words * 64; at += kLanes) {
    const uint64_t lanes = places[at / 64] >> at % 64 & LowBits(kLanes);
    const auto from = simd::LoadApart(values);
    const auto old = _mm512_loadu_si512(out + at);
    __m512i put;
    if constexpr (sizeof(U) == 1) {
      put = _mm512_mask_expand_epi8(old, lanes, from);
    } else if constexpr (sizeof(U) == 2) {
      put = _mm512_mask_expand_epi16(old, static_cast<__mmask32>(lanes), from);
    } else if constexpr (sizeof(U) == 4) {
      put = _mm512_mask_expand_epi32(old, static_cast<__mmask16>(lanes), from);
    } else {
      put = _mm512_mask_expand_epi64(old, static_cast<__mmask8>(lanes), from);
    }
    _mm512_storeu_si512(out + at, put);
    values += std::popcount(lanes);
  }
}
#endif

template<typename U>
void PutAt(const uint64_t* places, const U* values, size_t rows,
           U* out) noexcept {
  size_t word = 0;
#if defined(__x86_64__)
  if (HasAvx512Vbmi2()) {
    word = rows / 64;
    PutAtWide(places, values, word, out);
    values += CountBits(places, word);
  }
#endif
  for (; word * 64 < rows; ++word) {
    ForEachSetBit(places[word], [&](uint32_t bit) IRS_FORCE_INLINE {
      out[word * 64 + bit] = *values++;
    });
  }
}

template<typename U>
void TakeFew(Numbers<U>& numbers, size_t block, std::span<const uint16_t> rows,
             U* out) {
  if (numbers.ReadFew(block, rows, out)) {
    return;
  }
  alignas(64) U values[kBlockRows];
  numbers.Read(block, values);
  for (size_t i = 0; i != rows.size(); ++i) {
    out[i] = values[rows[i]];
  }
}

template<typename U>
struct KeepWithin {
  void operator()(const U* values, size_t count, uint64_t* mask) const {
    MaskWithin(values, count, range.least, range.most, mask);
  }

  ValueRange<U> range;
};

void KeepRuns(const uint16_t* starts, size_t count, const uint64_t* kept,
              size_t rows, uint64_t* mask) noexcept {
  std::fill_n(mask, kMaskWords, 0);
  bool inside = false;
  size_t from = 0;
  for (size_t word = 0; word * 64 <= count; ++word) {
    uint64_t turns = kept[word] ^ (kept[word] << 1 | (inside ? 1 : 0));
    for (; turns != 0; turns &= turns - 1) {
      const size_t run =
        word * 64 + static_cast<size_t>(std::countr_zero(turns));
      const size_t row = run == 0 ? 0 : run > count ? rows : starts[run - 1];
      if (inside) {
        MarkRows(from, row, mask);
      }
      from = row;
      inside = !inside;
    }
  }
  if (inside) {
    MarkRows(from, rows, mask);
  }
}

inline constexpr size_t kSkippedRuns = 8;
inline constexpr size_t kMostWalked = kBlockRows / 4;

template<typename U>
void PickFromRuns(uint16_t* starts, const U* values, size_t count,
                  std::span<const uint16_t> rows, U* out) noexcept {
  std::fill_n(starts + count, kSkippedRuns,
              std::numeric_limits<uint16_t>::max());
  size_t run = 0;
  uint16_t last = 0;
  for (size_t i = 0; i != rows.size(); ++i) {
    const uint16_t row = rows[i];
    run = row < last ? 0 : run;
    last = row;
    while (starts[run + kSkippedRuns - 1] <= row) {
      run += kSkippedRuns;
    }
    while (starts[run] <= row) {
      ++run;
    }
    out[i] = values[run];
  }
}

template<typename W>
struct StepRange {
  int64_t least = 0;
  int64_t most = 0;

  void Add(W low, unsigned bits) noexcept {
    using Signed = std::make_signed_t<W>;
    const __int128 from = static_cast<Signed>(low);
    const __int128 to = from + Ones(bits);
    least = std::min(least, static_cast<int64_t>(from));
    most = std::max(most, static_cast<int64_t>(std::min<__int128>(
                            to, std::numeric_limits<Signed>::max())));
  }

  template<typename U>
  bool Values(U first, size_t rows, U bias,
              ValueRange<U>& range) const noexcept {
    using Signed = std::make_signed_t<W>;
    __int128 down = static_cast<__int128>(least) * (rows - 1);
    __int128 up = static_cast<__int128>(most) * (rows - 1);
    if (down < std::numeric_limits<Signed>::min() ||
        up > std::numeric_limits<Signed>::max()) {
      if constexpr (std::is_same_v<U, W>) {
        return false;
      }
      down = std::numeric_limits<Signed>::min();
      up = std::numeric_limits<Signed>::max();
    }
    if (-down > first || up > static_cast<U>(~first)) {
      return false;
    }
    range = {static_cast<U>(first + down + bias),
             static_cast<U>(first + up + bias)};
    return true;
  }
};

template<typename W, typename U>
IRS_FORCE_INLINE void WidenAdd(const W* IRS_RESTRICT in, size_t count, U base,
                               U* IRS_RESTRICT out) noexcept {
  for (size_t i = 0; i != count; ++i) {
    out[i] = static_cast<U>(base + in[i]);
  }
}

template<typename F>
IRS_FORCE_INLINE void ForRows(size_t rows, const F& f) noexcept {
  WithAvx512([=] IRS_FORCE_INLINE {
    const F each = f;
    const size_t end = rows;
    for (size_t i = 0; i != end; ++i) {
      each(i);
    }
  });
}

template<typename W, typename U>
void WidenBlock(const W* in, size_t rows, U base, U* out) noexcept {
  WithAvx512([=] IRS_FORCE_INLINE { WidenAdd(in, rows, base, out); });
}

#if defined(__x86_64__)
template<typename W, typename U>
IRS_TARGET_AVX512 size_t AddUpWide(const W* steps, size_t rows, W offset,
                                   U base, W& sum, U* out) noexcept {
  using Sums = simd::Vec<W, 64 / sizeof(W)>;
  using Part = simd::Vec<std::make_signed_t<W>, 64 / sizeof(U)>;
  constexpr size_t kPart = simd::kLanes<Part>;
  using To = simd::Vec<U, kPart>;
  constexpr size_t kLanes = simd::kLanes<Sums>;
  Sums carry = Sums{} + sum;
  size_t i = 0;
  for (; i + kLanes <= rows; i += kLanes) {
    Sums sums = reinterpret_cast<Sums>(_mm512_loadu_si512(steps + i)) + offset;
    simd::ScanCarry(sums, carry);
    if constexpr (sizeof(W) == sizeof(U)) {
      simd::Store(out + i, sums + base);
    } else {
      const auto parts = std::bit_cast<std::array<Part, kLanes / kPart>>(sums);
#pragma clang loop unroll(full)
      for (size_t part = 0; part != parts.size(); ++part) {
        simd::Store(out + i + part * kPart,
                    __builtin_convertvector(parts[part], To) + base);
      }
    }
  }
  sum = carry[0];
  return i;
}
#endif

template<typename W, typename U>
void AddUp(W* steps, size_t rows, W offset, U base, U* out) noexcept {
  using Signed = std::make_signed_t<W>;
  size_t i = 0;
  W sum = 0;
#if defined(__x86_64__)
  if constexpr (sizeof(W) != sizeof(uint8_t)) {
    if (HasAvx512()) {
      i = AddUpWide(steps, rows, offset, base, sum, out);
    }
  }
#endif
  auto* const left = steps + i;
  PrefixSum<W, W, true>(reinterpret_cast<const uint8_t*>(left), rows - i, sum,
                        offset, left);
  WidenAdd(reinterpret_cast<const Signed*>(left), rows - i, base, out + i);
}

template<typename W, typename U>
void WidenRuns(const W* IRS_RESTRICT in, size_t rows, U base,
               const uint16_t* IRS_RESTRICT starts, const U* IRS_RESTRICT rises,
               size_t count, U* IRS_RESTRICT out) noexcept {
  constexpr size_t kStep = 16;
  size_t at = 0;
  size_t run = 0;
  for (; run != count && starts[run] + kStep <= rows; ++run) {
    const size_t to = starts[run];
    for (; at < to; at += kStep) {
      WidenAdd(in + at, kStep, base, out + at);
    }
    at = to;
    base = static_cast<U>(base + rises[run]);
  }
  for (; run <= count; ++run) {
    const size_t to = run == count ? rows : starts[run];
    WidenAdd(in + at, to - at, base, out + at);
    at = to;
    if (run != count) {
      base = static_cast<U>(base + rises[run]);
    }
  }
}

inline constexpr size_t kMostStride = 256;

template<typename U>
void FillStride(const U* firsts, size_t stride, U step, size_t rows,
                U* out) noexcept {
  using Lanes = simd::Vec<U, 64 / sizeof(U)>;
  constexpr size_t kLanes = simd::kLanes<Lanes>;
  constexpr size_t kPattern = 128;
  const size_t periods = (kPattern + stride - 1) / stride;
  const size_t size = periods * stride;
  alignas(64) U pattern[kPattern + kMostStride + kLanes];
  for (size_t period = 0; period != periods; ++period) {
    const auto rise = static_cast<U>(period * step);
    for (size_t i = 0; i != stride; ++i) {
      pattern[period * stride + i] = static_cast<U>(firsts[i] + rise);
    }
  }
  WithAvx512([=, from = &pattern[0]] IRS_FORCE_INLINE {
    const auto rise = static_cast<U>(periods * step);
    U base = 0;
    for (size_t at = 0; at < rows; at += size) {
      const size_t count = std::min(size, rows - at);
      size_t i = 0;
      for (; i < count && at + i + kLanes <= rows; i += kLanes) {
        simd::Store(out + at + i, simd::Load<Lanes>(from + i) + base);
      }
      for (; i < count; ++i) {
        out[at + i] = static_cast<U>(from[i] + base);
      }
      base = static_cast<U>(base + rise);
    }
  });
}

template<typename U>
void AddUpStride(const U* firsts, size_t stride, const U* steps, U least,
                 size_t rows, U* out) noexcept {
  using Lanes = simd::Vec<U, 64 / sizeof(U)>;
  constexpr size_t kLanes = simd::kLanes<Lanes>;
  alignas(64) U last[kMostStride + kLanes];
  std::copy_n(firsts, stride, last);
  std::copy_n(firsts, std::min(stride, rows), out);
  WithAvx512([=, sums = &last[0]] IRS_FORCE_INLINE {
    size_t at = stride;
    if (stride <= kLanes) {
      auto sum = simd::Load<Lanes>(sums);
      for (; at + kLanes <= rows; at += stride) {
        sum += simd::Load<Lanes>(steps + at) + least;
        simd::Store(out + at, sum);
      }
      simd::Store(sums, sum);
    }
    for (; at < rows; at += stride) {
      const size_t count = std::min(stride, rows - at);
      size_t i = 0;
      for (; i < count && at + i + kLanes <= rows; i += kLanes) {
        const auto sum = simd::Load<Lanes>(sums + i) +
                         simd::Load<Lanes>(steps + at + i) + least;
        simd::Store(sums + i, sum);
        simd::Store(out + at + i, sum);
      }
      for (; i < count; ++i) {
        sums[i] = static_cast<U>(sums[i] + steps[at + i] + least);
        out[at + i] = sums[i];
      }
    }
  });
}

class ReadAhead {
 public:
  IRS_FORCE_INLINE void Read(size_t block, const byte_type* next,
                             size_t bytes) noexcept {
    if (block == std::exchange(_next, block + 1)) {
      PrefetchBytes(next, std::min(bytes, kMostAhead));
    }
  }

 private:
  size_t _next = 0;
};

class PackedData {
 public:
  void Open(PartCursor& in, size_t blocks) { _offsets.Open(in, blocks + 1); }

  void OpenData(PartCursor& in, size_t size) {
    const size_t blocks = BlocksOf(size);
    if (blocks == 0) {
      return;
    }
    const uint64_t first = _offsets[blocks - 1];
    const uint64_t bits = _offsets[blocks] - first;
    CheckPart(bits <= 64 && first <= in.Remaining());
    _data = in.Take(first * kLaneBytes +
                    bitpack::PackedBytes(RowsOf(blocks - 1, size),
                                         static_cast<unsigned>(bits)));
  }

  struct Place {
    const byte_type* data;
    unsigned bits;
  };

  IRS_FORCE_INLINE Place Block(size_t block) const noexcept {
    const uint64_t first = _offsets[block];
    return {_data + first * kLaneBytes,
            static_cast<unsigned>(_offsets[block + 1] - first)};
  }

  void Prefetch(size_t block) const noexcept {
    const auto place = Block(block);
    PrefetchBytes(place.data, std::min(place.bits * kLaneBytes, kMostAhead));
  }

  IRS_FORCE_INLINE Place Read(size_t block) noexcept {
    const auto place = Block(block);
    const size_t bytes = place.bits * kLaneBytes;
    _ahead.Read(block, place.data + bytes, bytes);
    return place;
  }

 private:
  PackedLine _offsets;
  const byte_type* _data = nullptr;
  ReadAhead _ahead;
};

class Exceptions {
 public:
  void Open(PartCursor& in, size_t size) {
    _rows.Open(in, size);
    const uint64_t least = in.ReadVarint();
    _least = least >> 1 ^ (uint64_t{0} - (least & 1));
    const size_t blocks = BlocksOf(size);
    _ends.Open(in, blocks + 1);
    _highs = in.Take((_ends[blocks] + 7) / 8);
  }

  bool Any() const noexcept { return _rows->Size() != 0; }

  bool In(size_t block) noexcept { return Any() && _rows.At(block).count != 0; }

  template<typename U>
  size_t List(size_t block, unsigned bits, uint16_t* rows,
              U* IRS_RESTRICT rises) noexcept {
    const auto& place = _rows.At(block);
    const size_t count = place.count;
    if (count != 0) {
      _rows->List(block, place, rows);
      const auto [from, width] = Highs(block, count);
      UnpackFrom(_highs, from, width, count, rises);
      const auto least = static_cast<U>(_least);
      for (size_t i = 0; i != count; ++i) {
        rises[i] =
          static_cast<U>(uint64_t{static_cast<U>(rises[i] + least)} << bits);
      }
    }
    return count;
  }

  template<typename U>
  void Add(size_t block, unsigned bits, std::span<const uint16_t> rows,
           U* out) noexcept {
    _rows.FindMembers(block, rows, [&](size_t i, size_t at) {
      const auto [from, width] = Highs(block, _rows.At(block).count);
      const uint64_t high =
        width == 0 ? 0 : BitsAt(_highs, from + at * width, width);
      out[i] = static_cast<U>(
        out[i] + (uint64_t{static_cast<U>(high + _least)} << bits));
    });
  }

 private:
  struct Place {
    uint64_t from;
    unsigned width;
  };

  Place Highs(size_t block, size_t count) const noexcept {
    const uint64_t from = _ends[block];
    return {from, static_cast<unsigned>(
                    std::min<uint64_t>((_ends[block + 1] - from) / count, 64))};
  }

  RowSetWalk _rows;
  PackedLine _ends;
  const byte_type* _highs = nullptr;
  uint64_t _least = 0;
};

template<typename U>
class LineNumbers final : public Numbers<U> {
 public:
  LineNumbers(PartCursor& in, size_t size, U bias)
    : Numbers<U>{size}, _bias{bias} {
    _line.Open(in, size);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto step = static_cast<U>(_line[1] - _line[0]);
    auto value = At(block * kBlockRows);
    for (size_t i = 0; i != rows; ++i) {
      out[i] = value;
      value = static_cast<U>(value + step);
    }
  }

  U At(size_t index) final { return static_cast<U>(_line[index] + _bias); }

  size_t AloneRows() const noexcept final { return kBlockRows; }

  bool RandomAccess() const noexcept final { return true; }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    const size_t first = block * kBlockRows;
    range = {At(first), At(first + RowsOf(block, this->Size()) - 1)};
    return true;
  }

  size_t SameUntil(size_t index) final {
    return _line.Constant() ? this->Size() : index + 1;
  }

  void Describe(std::string& out) const final { out += "line"; }

 private:
  size_t KnownRuns(size_t, uint64_t*, U* values) final {
    if (!_line.Constant()) {
      return 0;
    }
    values[0] = At(0);
    return 1;
  }

  PackedLine _line;
  U _bias;
};

bool FollowEachOther(std::span<const uint16_t> rows) noexcept {
  const uint16_t first = rows[0];
  unsigned apart = 0;
  for (size_t i = 0; i != rows.size(); ++i) {
    apart |= rows[i] ^ (first + static_cast<unsigned>(i));
  }
  return apart == 0;
}

template<typename U, typename W>
class PackedNumbers final : public Numbers<U> {
 public:
  PackedNumbers(PartCursor& in, size_t size, bool patched, U bias)
    : Numbers<U>{size}, _bias{bias} {
    const size_t blocks = BlocksOf(size);
    _packed.Open(in, blocks);
    _bases.Open(in, blocks);
    if (patched) {
      _exceptions.Open(in, size);
    }
    in.Align();
    _packed.OpenData(in, size);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto [data, bits] = _packed.Read(block);
    const auto base = static_cast<U>(_bases[block] + _bias);
    if constexpr (std::is_same_v<U, W>) {
      bitpack::UnpackBlock<U>(data, rows, bits, base, out);
    } else {
      alignas(64) W values[kBlockRows];
      bitpack::UnpackBlock<W>(data, rows, bits, 0, values);
      WidenBlock(values, rows, base, out);
    }
    if (_exceptions.Any()) {
      uint16_t at[kListRoom];
      U rises[kBlockRows];
      const size_t count = _exceptions.List(block, bits, at, rises);
      for (size_t i = 0; i != count; ++i) {
        out[at[i]] = static_cast<U>(out[at[i]] + rises[i]);
      }
    }
  }

  U At(size_t index) final {
    const auto row = static_cast<uint16_t>(index % kBlockRows);
    U value;
    Take(index / kBlockRows, {&row, 1}, &value);
    return value;
  }

  bool Within(size_t block, const ValueRange<U>& range, uint64_t* mask) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto [data, bits] = _packed.Read(block);
    const auto least = static_cast<U>(_bases[block]);
    const auto from = static_cast<U>(range.least - _bias);
    const auto to = static_cast<U>(range.most - _bias);
    const U low = from > least ? static_cast<U>(from - least) : U{0};
    const U rise = to >= least ? static_cast<U>(to - least) : U{0};
    const uint64_t most = Ones(bits);
    alignas(64) W values[kBlockRows];
    const bool patched = _exceptions.In(block);
    const bool some = to >= least && low <= most;
    if (some || patched) {
      bitpack::UnpackBlock<W>(data, rows, bits, 0, values);
    }
    std::fill_n(mask, kMaskWords, 0);
    if (some) {
      MaskWithin(values, rows, static_cast<W>(low),
                 static_cast<W>(std::min<uint64_t>(rise, most)), mask);
    }
    if (patched) {
      uint16_t at[kListRoom];
      U rises[kBlockRows];
      const size_t count = _exceptions.List(block, bits, at, rises);
      for (size_t i = 0; i != count; ++i) {
        rises[i] = static_cast<U>(rises[i] + least + values[at[i]]);
      }
      uint64_t kept[kMaskWords];
      MaskWithin(rises, count, from, to, kept);
      PutVerdicts(at, count, kept, 0, mask);
    }
    return true;
  }

  bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
              uint64_t* mask) final {
    if (_packed.Block(block).bits != 0) {
      return false;
    }
    uint16_t at[kListRoom];
    U values[kBlockRows + 1];
    const size_t count =
      _exceptions.Any() ? _exceptions.List(block, 0, at, values + 1) : 0;
    const auto base = static_cast<U>(_bases[block] + _bias);
    values[0] = base;
    for (size_t i = 1; i <= count; ++i) {
      values[i] = static_cast<U>(values[i] + base);
    }
    uint64_t kept[kMaskWords + 1];
    keep(values, count + 1, kept);
    std::fill_n(mask, kMaskWords, (kept[0] & 1) != 0 ? ~uint64_t{0} : 0);
    PutVerdicts(at, count, kept, 1, mask);
    ClearFrom(RowsOf(block, this->Size()), mask);
    return true;
  }

  size_t AloneRows() const noexcept final { return 1; }

  bool RandomAccess() const noexcept final { return true; }

  void Prefetch(size_t block, size_t row) const noexcept final {
    constexpr unsigned kNarrow = 8;
    const auto [data, bits] = _packed.Block(block);
    if (bits <= kNarrow) {
      _packed.Prefetch(block);
    } else {
      const auto* const at = bitpack::LaneValueAt<W>(data, bits, row);
      __builtin_prefetch(at);
      __builtin_prefetch(at + kLaneBytes);
    }
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    if (_exceptions.In(block)) {
      return false;
    }
    range = RangeUpTo(static_cast<U>(_bases[block]),
                      Ones(_packed.Block(block).bits), _bias);
    return true;
  }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, "packed", _exceptions.Any() ? "+patch" : "");
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    Take(block, rows, out);
    return true;
  }

  void Take(size_t block, std::span<const uint16_t> rows, U* out) noexcept {
    const size_t size = RowsOf(block, this->Size());
    const auto [data, bits] = _packed.Block(block);
    const auto base = static_cast<U>(_bases[block] + _bias);
    if (rows.size() <= kMostPicked) {
      for (size_t i = 0; i != rows.size(); ++i) {
        out[i] = static_cast<U>(
          base + bitpack::BlockValue<W>(data, size, bits, rows[i]));
      }
    } else if (FollowEachOther(rows)) {
      alignas(64) W values[kFewRows + kLaneBytes];
      bitpack::UnpackRange<W>(data, size, bits, rows.front(), rows.size(),
                              values);
      for (size_t i = 0; i != rows.size(); ++i) {
        out[i] = static_cast<U>(base + values[i]);
      }
    } else {
      alignas(64) W values[kBlockRows];
      bitpack::UnpackBlock<W>(data, size, bits, 0, values);
      for (size_t i = 0; i != rows.size(); ++i) {
        out[i] = static_cast<U>(base + values[rows[i]]);
      }
    }
    if (_exceptions.Any()) {
      _exceptions.Add(block, bits, rows, out);
    }
  }

  PackedData _packed;
  PackedLine _bases;
  Exceptions _exceptions;
  U _bias;
};

template<typename U>
bool BoundsOfRising(const PackedLine& firsts, size_t block, size_t size, U bias,
                    ValueRange<U>& range) noexcept {
  if (block + 1 == BlocksOf(size)) {
    return false;
  }
  range = {static_cast<U>(firsts[block] + bias),
           static_cast<U>(firsts[block + 1] + bias)};
  return true;
}

template<typename U, typename W>
class DeltaNumbers final : public Numbers<U> {
 public:
  DeltaNumbers(PartCursor& in, size_t size, bool patched, bool rising, U bias)
    : Numbers<U>{size}, _bias{bias}, _rising{rising} {
    const size_t blocks = BlocksOf(size);
    _packed.Open(in, blocks);
    _firsts.Open(in, blocks);
    _least.Open(in, blocks);
    if (patched) {
      _exceptions.Open(in, size);
    }
    in.Align();
    _packed.OpenData(in, size);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto [data, bits] = _packed.Read(block);
    const auto first = static_cast<U>(_firsts[block] + _bias);
    const auto least = static_cast<W>(_least[block]);
    uint16_t starts[kListRoom];
    U rises[kBlockRows];
    const size_t count =
      _exceptions.Any() ? _exceptions.List(block, bits, starts, rises) : 0;
    if constexpr (std::is_same_v<U, W>) {
      if (count == 0) {
        bitpack::UnpackSteps<U>(data, rows, bits, first, least, out);
        return;
      }
    }
    using Signed = std::make_signed_t<W>;
    alignas(64) W values[kBlockRows];
    bitpack::UnpackSteps<W>(data, rows, bits, 0, least, values);
    const auto* const steps = reinterpret_cast<const Signed*>(values);
    if (count == 0) {
      WidenBlock(steps, rows, first, out);
    } else {
      WidenRuns(steps, rows, first, starts, rises, count, out);
    }
  }

  U At(size_t index) final {
    alignas(64) U values[kBlockRows];
    Read(index / kBlockRows, values);
    return values[index % kBlockRows];
  }

  void Prefetch(size_t block, size_t) const noexcept final {
    _packed.Prefetch(block);
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    if (_rising && BoundsOfRising(_firsts, block, this->Size(), _bias, range)) {
      return true;
    }
    if (_exceptions.In(block)) {
      return false;
    }
    StepRange<W> steps;
    steps.Add(static_cast<W>(_least[block]), _packed.Block(block).bits);
    return steps.Values(static_cast<U>(_firsts[block]),
                        RowsOf(block, this->Size()), _bias, range);
  }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, "delta", _exceptions.Any() ? "+patch" : "");
  }

 private:
  PackedData _packed;
  PackedLine _firsts;
  PackedLine _least;
  Exceptions _exceptions;
  U _bias;
  bool _rising;
};

template<typename U, typename W, bool kDelta>
class BinNumbers final : public Numbers<U> {
 public:
  BinNumbers(PartCursor& in, size_t size, U bias)
    : Numbers<U>{size}, _bias{bias} {
    const size_t blocks = BlocksOf(size);
    const byte_type head = in.ReadByte();
    const size_t bins = size_t{head} % 16 + 1;
    _holds_nulls = (head & 32) != 0;
    const size_t used = bins - (_holds_nulls ? 1 : 0);
    _coded = (head & 16) != 0;
    _null_bin = static_cast<uint8_t>(bins - 1);
    _id_bits = static_cast<unsigned>(std::bit_width(bins - 1));
    if (_coded) {
      _tree.Open(in, bins);
    }
    PackedLine line;
    line.Open(in, bins);
    const auto* const widths = in.Take(bins);
    std::array<W, kMostBins> lows;
    for (size_t bin = 0; bin != bins; ++bin) {
      lows[bin] = static_cast<W>(line[bin]);
      CheckPart(widths[bin] <= 8 * sizeof(W));
    }
    _table.Set({lows.data(), bins}, {widths, bins});
    if constexpr (!kDelta) {
      _least = *std::min_element(lows.begin(), lows.begin() + used);
    }
    for (size_t bin = 0; bin != used; ++bin) {
      if constexpr (kDelta) {
        _steps.Add(lows[bin], widths[bin]);
      } else {
        const uint64_t rise = uint64_t{lows[bin]} - _least;
        _rise = std::max(_rise, rise + std::min(Ones(widths[bin]), ~rise));
      }
    }
    _bases.Open(in, blocks);
    _offsets.Open(in, blocks + 1);
    if (!kDelta && _bases.Constant() &&
        std::all_of(widths, widths + used,
                    [](byte_type width) { return width == 0; })) {
      _list = {.size = used, .end = in.Position()};
    }
    _data = in.Take(_offsets[blocks]);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    alignas(64) uint8_t ids[kBlockRows + 64];
    const uint64_t offset = _offsets[block];
    const auto* in = _data + offset;
    const uint64_t bytes = _offsets[block + 1] - offset;
    _ahead.Read(block, in + bytes, bytes);
    const size_t bit = ReadIds(in, rows, ids);
    if (_holds_nulls) {
      KeepNulls(block, rows, ids);
    }
    const auto base = static_cast<U>(_bases[block] + _bias);
    if constexpr (!kDelta) {
      if (_table.ReadsAtOnce()) {
        _table.Read(in, bit, rows, ids, base, out);
        return;
      }
    }
    alignas(64) W values[kBlockRows];
    _table.Unpack(in, bit, rows, rows, ids, values);
    if constexpr (kDelta) {
      values[0] = 0;
      AddUp(values, rows, W{0}, base, out);
    } else {
      WidenBlock(values, rows, base, out);
    }
  }

  U At(size_t index) final {
    const size_t block = index / kBlockRows;
    const size_t at = index % kBlockRows;
    if constexpr (kDelta) {
      alignas(64) U values[kBlockRows];
      Read(block, values);
      return values[at];
    }
    alignas(64) uint8_t ids[kBlockRows + 64];
    alignas(64) W values[kBlockRows];
    const auto* in = _data + _offsets[block];
    const size_t rows = RowsOf(block, this->Size());
    const size_t bit = ReadIds(in, rows, ids);
    _table.Unpack(in, bit, rows, at + 1, ids, values);
    return static_cast<U>(static_cast<U>(_bases[block] + _bias) + values[at]);
  }

  size_t AloneRows() const noexcept final { return kDelta ? 0 : 1; }

  void Prefetch(size_t block, size_t) const noexcept final {
    const uint64_t offset = _offsets[block];
    PrefetchBytes(_data + offset,
                  std::min<uint64_t>(_offsets[block + 1] - offset, kMostAhead));
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    const auto base = static_cast<U>(_bases[block]);
    if constexpr (kDelta) {
      return _steps.Values(base, RowsOf(block, this->Size()), _bias, range);
    } else {
      range = RangeUpTo(static_cast<U>(base + _least), _rise, _bias);
      return true;
    }
  }

  void Nulls(size_t block, uint64_t* mask) final {
    const auto& kept = _nulls[block % _nulls.size()];
    if (kept.block != block) {
      alignas(64) uint8_t ids[kBlockRows + 64];
      const size_t rows = RowsOf(block, this->Size());
      ReadIds(_data + _offsets[block], rows, ids);
      KeepNulls(block, rows, ids);
    }
    std::copy_n(kept.mask.data(), (RowsOf(block, this->Size()) + 63) / 64,
                mask);
  }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final {
    const auto base = static_cast<U>(_bases[0] + _bias);
    for (size_t bin = 0; bin != _list.size; ++bin) {
      out[bin] = static_cast<U>(base + _table.Low(bin));
    }
  }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, kDelta ? "delta+" : "", _coded ? "coded" : "bins",
                    size_t{_null_bin} + 1, _holds_nulls ? "+null" : "");
  }

 private:
  struct KeptNulls {
    size_t block = ~size_t{0};
    std::array<uint64_t, kMaskWords> mask;
  };

  void KeepNulls(size_t block, size_t rows, const uint8_t* ids) noexcept {
    auto& kept = _nulls[block % _nulls.size()];
    for (size_t first = 0; first < rows; first += 64) {
      kept.mask[first / 64] =
        simd::MoveMask(simd::Load<simd::U8x64>(ids + first) == _null_bin);
    }
    kept.block = block;
  }

  size_t ReadIds(const byte_type* in, size_t rows,
                 uint8_t* ids) const noexcept {
    if (_coded) {
      return _tree.Unpack(in, 0, rows, ids);
    }
    bitpack::UnpackBlock<uint8_t>(in, rows, _id_bits, 0, ids);
    return 8 * bitpack::PackedBytes(rows, _id_bits);
  }

  BinTable<W> _table;
  ValueList _list;
  std::array<KeptNulls, 2> _nulls;
  PivotTree _tree;
  PackedLine _bases;
  PackedLine _offsets;
  const byte_type* _data = nullptr;
  ReadAhead _ahead;
  StepRange<W> _steps;
  uint64_t _rise = 0;
  W _least = 0;
  unsigned _id_bits = 0;
  uint8_t _null_bin = 0;
  bool _holds_nulls = false;
  bool _coded = false;
  U _bias;
};

template<typename U>
NumbersPtr<U> OpenListed(PartCursor& in, size_t size, U bias, ValueList& list) {
  const size_t begin = in.Position();
  auto values = OpenNumbers<U>(in, size, bias);
  list = values->List();
  if (list.begin == 0) {
    list = {.size = size, .begin = begin, .end = in.Position()};
  }
  return values;
}

template<typename U>
void ReadListed(NumberCursor<U>& values, U* out) {
  if (values->List().begin != 0) {
    values->ReadList(out);
  } else {
    values.Copy(0, values->Size(), out);
  }
}

template<typename U>
size_t ReadRuns(NumberCursor<U>& stored, size_t before, size_t count,
                uint64_t* starts, U* values) {
  const size_t passed = starts[0] & 1;
  starts[0] &= ~uint64_t{1};
  const size_t runs = count + 1 - passed;
  stored.Copy(before + passed, runs, values);
  return runs;
}

bool AnyKept(uint64_t* verdicts, size_t count) noexcept {
  const size_t words = (count + 63) / 64;
  verdicts[words - 1] &= LowBits(count - (words - 1) * 64);
  return std::any_of(verdicts, verdicts + words,
                     [](uint64_t word) { return word != 0; });
}

template<typename U, typename ListBounds>
void TakeKept(const U* values, size_t count, KeepValues<U> keep,
              ListBounds&& list_bounds, KeptRuns<U>& kept) {
  kept.size = 0;
  uint64_t verdicts[kMaskWords + 1];
  keep(values, count, verdicts);
  if (!AnyKept(verdicts, count)) {
    return;
  }
  uint16_t begin[kListRoom + 1];
  const uint16_t* const end = list_bounds(begin);
  size_t size = 0;
  for (size_t at = 0; at < count; at += 64) {
    ForEachSetBit(verdicts[at / 64], [&](uint32_t bit) IRS_FORCE_INLINE {
      kept.begin[size] = begin[at + bit];
      kept.end[size] = end[at + bit];
      kept.values[size] = values[at + bit];
      ++size;
    });
  }
  kept.size = size;
}

template<typename U>
class RunNumbers final : public Numbers<U> {
 public:
  RunNumbers(PartCursor& in, size_t size, bool shared, U bias)
    : Numbers<U>{size}, _shared{shared}, _values{Open(in, size, bias)} {}

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto& place = _starts.At(block);
    U values[kBlockRows + kRunsRoom];
    _values.Copy(place.before, place.count + 1, values);
    if (PaysToExpand(place.count, rows)) {
      uint64_t mask[kMaskWords];
      _starts->Mask(block, place, mask);
      ExpandRuns(mask, values, rows, out);
      return;
    }
    uint16_t starts[kListRoom];
    _starts->List(block, place, starts);
    FillRuns(starts, values, place.count, rows, out);
  }

  U At(size_t index) final { return _values->At(_starts->Rank(index + 1)); }

  size_t AloneRows() const noexcept final { return 1; }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final { ReadListed(_values, out); }

  size_t SameUntil(size_t index) final {
    uint32_t from = index % kBlockRows + 1;
    for (size_t block = index / kBlockRows; block != BlocksOf(this->Size());
         ++block) {
      const auto& place = _starts.At(block);
      if (place.count != 0 && from != kBlockRows) {
        uint64_t mask[kMaskWords] = {};
        _starts->Mask(block, place, mask);
        const auto next = NextSetBit(mask, from, kMaskWords);
        if (next != kBlockRows) {
          return block * kBlockRows + next;
        }
      }
      from = 0;
    }
    return this->Size();
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    const auto& place = _starts.At(block);
    if (place.count > 1) {
      return false;
    }
    if (place.count == 1) {
      uint16_t start[kListRoom];
      _starts->List(block, place, start);
      if (start[0] != 0) {
        return false;
      }
    }
    range.least = range.most = Value(place.before + place.count);
    return true;
  }

  bool Within(size_t block, const ValueRange<U>& range, uint64_t* mask) final {
    return Filter(block, 0, KeepWithin<U>{range}, mask);
  }

  bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
              uint64_t* mask) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto& place = _starts.At(block);
    if (place.count * 4 > rows) {
      return false;
    }
    U room[kBlockRows + kRunsRoom];
    uint64_t kept[kMaskWords + 1];
    keep(_values.Range(place.before, place.count + 1, room), place.count + 1,
         kept);
    if (!KeepAlike(place.count + 1, kept, rows, mask)) {
      uint16_t starts[kListRoom];
      _starts->List(block, place, starts);
      KeepRuns(starts, place.count, kept, rows, mask);
    }
    return true;
  }

  bool FilterRuns(size_t block, KeepValues<U> keep, KeptRuns<U>& kept) final {
    const size_t rows = RowsOf(block, this->Size());
    const auto& place = _starts.At(block);
    if (place.count * 4 > rows) {
      return false;
    }
    U room[kBlockRows + kRunsRoom];
    TakeKept<U>(
      _values.Range(place.before, place.count + 1, room), place.count + 1, keep,
      [&](uint16_t* bounds) {
        bounds[0] = 0;
        _starts->List(block, place, bounds + 1);
        bounds[place.count + 1] = static_cast<uint16_t>(rows);
        return bounds + 1;
      },
      kept);
    return true;
  }

  void Describe(std::string& out) const final {
    out += _shared ? "shared runs(" : "runs(";
    _values->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    const auto& place = _starts.At(block);
    if (place.count > kMostWalked) {
      return false;
    }
    U room[kMostWalked + 1];
    uint16_t starts[kListRoom];
    _starts->List(block, place, starts);
    PickFromRuns(starts, _values.Range(place.before, place.count + 1, room),
                 place.count, rows, out);
    return true;
  }

  size_t KnownRuns(size_t block, uint64_t* starts, U* values) final {
    const auto& place = _starts.At(block);
    _starts->Mask(block, place, starts);
    return ReadRuns(_values, place.before, place.count, starts, values);
  }

  NumbersPtr<U> Open(PartCursor& in, size_t size, U bias) {
    if (_shared) {
      auto there = in.TakeInSource();
      _starts.Open(there, size);
    } else {
      _starts.Open(in, size);
    }
    return OpenListed<U>(in, _starts->Size() + 1, bias, _list);
  }

  U Value(size_t run) {
    return _values.Block(run / kBlockRows)[run % kBlockRows];
  }

  bool _shared;
  ValueList _list;
  RowSetWalk _starts;
  NumberCursor<U> _values;
};

template<typename U>
class NumberTable {
 public:
  void Open(PartCursor& in, size_t size, U bias) {
    _size = size;
    _stored = OpenNumbers<U>(in, size, bias);
    _random = _stored->RandomAccess();
  }

  size_t Size() const noexcept { return _size; }

  const Numbers<U>& Stored() const noexcept { return *_stored; }

  const U* Entries() {
    if (_entries.empty()) {
      _entries.resize(BlocksOf(_size) * kBlockRows);
      for (size_t block = 0; block != BlocksOf(_size); ++block) {
        _stored->Read(block, _entries.data() + block * kBlockRows);
      }
    }
    return _entries.data();
  }

  U At(size_t entry) {
    constexpr size_t kPrice = 32;
    if (_entries.empty() && _random && (_taken += kPrice) < _size) {
      return _stored->At(entry);
    }
    return Entries()[entry];
  }

 private:
  size_t _size = 0;
  size_t _taken = 0;
  bool _random = false;
  NumbersPtr<U> _stored;
  ScratchVector<U> _entries;
};

template<typename U, typename C>
class DictionaryNumbers final : public Numbers<U> {
 public:
  DictionaryNumbers(PartCursor& in, size_t size, DictionaryUse use, U bias)
    : Numbers<U>{size}, _bias{bias}, _use{use} {
    const size_t entries = in.ReadVarint();
    CheckPart(entries != 0 && entries <= size && use <= DictionaryUse::Clamped);
    _last = static_cast<C>(
      std::min<uint64_t>(entries - 1, std::numeric_limits<C>::max()));
    _codes = OpenNumbers<C>(in, size);
    _list = {.size = entries, .begin = in.Position()};
    _table.Open(in, entries, bias);
    _list.end = in.Position();
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const U* entries = _table.Entries();
    alignas(64) C codes[kBlockRows];
    ReadCodes(block, codes);
    for (size_t i = 0; i != rows; ++i) {
      out[i] = entries[codes[i]];
    }
  }

  U At(size_t index) final {
    return _table.At(std::min(_codes->At(index), _last));
  }

  size_t AloneRows() const noexcept final { return _codes->AloneRows(); }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _codes->Prefetch(block, row);
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    ValueRange<C> codes;
    if (_use == DictionaryUse::Clamped || !_codes->Bounds(block, codes) ||
        (_use != DictionaryUse::Sorted && codes.least != codes.most)) {
      return false;
    }
    const size_t last = std::min<size_t>(codes.most, _table.Size() - 1);
    range = {_table.At(codes.least), _table.At(last)};
    return true;
  }

  bool Within(size_t block, const ValueRange<U>& range, uint64_t* mask) final {
    if (_use != DictionaryUse::Sorted) {
      return false;
    }
    const std::span entries{_table.Entries(), _table.Size()};
    const auto from = static_cast<U>(range.least - _bias);
    const auto to = static_cast<U>(range.most - _bias);
    const auto less = [&](U limit) {
      return static_cast<size_t>(
        absl::c_partition_point(
          entries,
          [&](U entry) { return static_cast<U>(entry - _bias) < limit; }) -
        entries.begin());
    };
    const size_t first = less(from);
    const size_t end =
      to == std::numeric_limits<U>::max() ? entries.size() : less(to + 1);
    if (first >= end) {
      std::fill_n(mask, kMaskWords, 0);
      return true;
    }
    const ValueRange<C> codes{static_cast<C>(first), static_cast<C>(end - 1)};
    if (!_codes->Within(block, codes, mask)) {
      alignas(64) C values[kBlockRows];
      _codes->Read(block, values);
      std::fill_n(mask, kMaskWords, 0);
      MaskWithin(values, RowsOf(block, this->Size()), codes.least, codes.most,
                 mask);
    }
    return true;
  }

  bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
              uint64_t* mask) final {
    if (!_kept.Known()) {
      if (_table.Size() * kRowsPerEntry > rows_to_judge) {
        return false;
      }
      const size_t entries = _table.Size();
      std::vector<uint64_t> mask(entries / 64 + 1);
      keep(_table.Entries(), entries, mask.data());
      _kept.Set(std::move(mask), entries);
    }
    std::fill_n(mask, kMaskWords, 0);
    if (_kept.None()) {
      return true;
    }
    const auto by_code = [&](const C* codes, size_t count, uint64_t* kept) {
      _kept.Mask(codes, count, kept);
    };
    if (_use == DictionaryUse::Clamped ||
        !_codes->Filter(block, rows_to_judge, by_code, mask)) {
      alignas(64) C codes[kBlockRows];
      ReadCodes(block, codes);
      _kept.Mask(codes, RowsOf(block, this->Size()), mask);
    }
    return true;
  }

  bool FilterRuns(size_t block, KeepValues<U> keep, KeptRuns<U>& kept) final {
    const auto look_up = [&](const C* codes, size_t count, U* values) {
      for (size_t i = 0; i != count; ++i) {
        values[i] = _table.At(std::min(codes[i], _last));
      }
    };
    const auto by_code = [&](const C* codes, size_t count, uint64_t* verdicts) {
      std::array<U, kMostKeptRuns> values;
      SDB_ASSERT(count <= values.size());
      look_up(codes, count, values.data());
      keep(values.data(), count, verdicts);
    };
    KeptRuns<C> codes;
    if (!_codes->FilterRuns(block, by_code, codes)) {
      return false;
    }
    kept.size = codes.size;
    std::copy_n(codes.begin.data(), codes.size, kept.begin.data());
    std::copy_n(codes.end.data(), codes.size, kept.end.data());
    look_up(codes.values.data(), codes.size, kept.values.data());
    return true;
  }

  void Nulls(size_t block, uint64_t* mask) final { _codes->Nulls(block, mask); }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final {
    std::copy_n(_table.Entries(), _table.Size(), out);
  }

  size_t SameUntil(size_t index) final { return _codes->SameUntil(index); }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, _use == DictionaryUse::Sorted ? "dict" : "often",
                    _table.Size(), "(");
    _codes->Describe(out);
    out += ", ";
    _table.Stored().Describe(out);
    out += ")";
  }

 private:
  static constexpr size_t kRowsPerEntry = 4;

  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    C codes[kFewRows];
    TakeFew(*_codes, block, rows, codes);
    for (size_t i = 0; i != rows.size(); ++i) {
      out[i] = _table.At(std::min(codes[i], _last));
    }
    return true;
  }

  size_t KnownRuns(size_t block, uint64_t* starts, U* values) final {
    C codes[kBlockRows + kRunsRoom];
    const size_t runs = _codes->Runs(block, starts, codes);
    const U* const entries = _table.Entries();
    for (size_t i = 0; i != runs; ++i) {
      values[i] = entries[std::min(codes[i], _last)];
    }
    return runs;
  }

  void ReadCodes(size_t block, C* codes) {
    _codes->Read(block, codes);
    if (_use == DictionaryUse::Clamped) {
      for (size_t i = 0; i != RowsOf(block, this->Size()); ++i) {
        codes[i] = std::min(codes[i], _last);
      }
    }
  }

  NumberTable<U> _table;
  KeptEntries _kept;
  NumbersPtr<C> _codes;
  ValueList _list;
  U _bias;
  C _last = 0;
  DictionaryUse _use;
};

template<typename U, typename H, typename L>
class CutNumbers final : public Numbers<U> {
 public:
  CutNumbers(PartCursor& in, size_t size, U bias) : Numbers<U>{size} {
    _unit = static_cast<U>(in.ReadVarint());
    _least = static_cast<U>(in.ReadVarint());
    _base = static_cast<U>(_least + bias);
    _high = OpenNumbers<H>(in, size);
    _low = OpenNumbers<L>(in, size);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    alignas(64) H high[kBlockRows];
    alignas(64) L low[kBlockRows];
    _high->Read(block, high);
    _low->Read(block, low);
    if (std::has_single_bit(_unit)) {
      const auto shift = static_cast<unsigned>(std::countr_zero(_unit));
      ForRows(rows, [out, above = &high[0], below = &low[0], shift,
                     base = _base](size_t i) IRS_FORCE_INLINE {
        out[i] =
          static_cast<U>((static_cast<U>(above[i]) << shift) + below[i] + base);
      });
    } else {
      ForRows(rows, [out, above = &high[0], below = &low[0], unit = _unit,
                     base = _base](size_t i) IRS_FORCE_INLINE {
        out[i] =
          static_cast<U>(static_cast<U>(above[i]) * unit + below[i] + base);
      });
    }
  }

  U At(size_t index) final {
    return static_cast<U>(static_cast<U>(_high->At(index)) * _unit +
                          _low->At(index) + _base);
  }

  size_t AloneRows() const noexcept final {
    return std::min(_high->AloneRows(), _low->AloneRows());
  }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _high->Prefetch(block, row);
    _low->Prefetch(block, row);
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    ValueRange<H> high;
    if (!_high->Bounds(block, high)) {
      return false;
    }
    const auto from = static_cast<U>(static_cast<U>(high.least) * _unit);
    const auto rise =
      (static_cast<unsigned __int128>(high.most - high.least) + 1) * _unit - 1;
    range = RangeUpTo(static_cast<U>(_least + from), rise,
                      static_cast<U>(_base - _least));
    return true;
  }

  void Nulls(size_t block, uint64_t* mask) final { _high->Nulls(block, mask); }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, "cut", uint64_t{_unit}, "(");
    _high->Describe(out);
    out += ", ";
    _low->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    H high[kFewRows];
    L low[kFewRows];
    TakeFew(*_high, block, rows, high);
    TakeFew(*_low, block, rows, low);
    for (size_t i = 0; i != rows.size(); ++i) {
      out[i] = static_cast<U>(static_cast<U>(high[i]) * _unit + low[i] + _base);
    }
    return true;
  }

  U _unit = 0;
  U _least = 0;
  U _base = 0;
  NumbersPtr<H> _high;
  NumbersPtr<L> _low;
};

template<typename U>
class PatchNumbers final : public Numbers<U> {
 public:
  PatchNumbers(PartCursor& in, size_t size, U bias)
    : Numbers<U>{size}, _values{Open(in, size, bias)} {
    _inner = OpenNumbers<U>(in, size, bias);
  }

  void Read(size_t block, U* out) final {
    _inner->Read(block, out);
    const auto& place = _rows.At(block);
    if (place.count == 0) {
      return;
    }
    U values[kBlockRows + kRunsRoom];
    _values.Copy(place.before, place.count, values);
    uint64_t places[kMaskWords] = {};
    _rows->Mask(block, place, places);
    PutAt(places, values, RowsOf(block, this->Size()), out);
  }

  U At(size_t index) final {
    const size_t block = index / kBlockRows;
    const auto& place = _rows.At(block);
    const auto [members, before] =
      _rows->From(block, place, index % kBlockRows, 1);
    return members != 0 ? _values->At(place.before + before)
                              : _inner->At(index);
  }

  size_t AloneRows() const noexcept final {
    return std::min<size_t>(_inner->AloneRows(), 1);
  }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _inner->Prefetch(block, row);
  }

  bool Within(size_t block, const ValueRange<U>& range, uint64_t* mask) final {
    return Filter(block, 0, KeepWithin<U>{range}, mask);
  }

  bool Usual(size_t block, U& usual) final {
    ValueRange<U> range;
    if (!_inner->Bounds(block, range) || range.least != range.most) {
      return false;
    }
    usual = range.least;
    return true;
  }

  size_t Others(size_t block, uint64_t* places, U* values) final {
    const auto& place = _rows.At(block);
    _rows->Mask(block, place, places);
    _values.Copy(place.before, place.count, values);
    return place.count;
  }

  bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
              uint64_t* mask) final {
    U usual;
    if (!Usual(block, usual)) {
      return false;
    }
    const auto& place = _rows.At(block);
    uint64_t verdict[1];
    keep(&usual, 1, verdict);
    std::fill_n(mask, kMaskWords, (verdict[0] & 1) != 0 ? ~uint64_t{0} : 0);
    if (place.count != 0) {
      U room[kBlockRows];
      uint64_t kept[kMaskWords + 2] = {};
      keep(_values.Range(place.before, place.count, room), place.count, kept);
      uint64_t places[kMaskWords] = {};
      _rows->Mask(block, place, places);
      PutVerdicts(places, kept, mask);
    }
    ClearFrom(RowsOf(block, this->Size()), mask);
    return true;
  }

  bool FilterRuns(size_t block, KeepValues<U> keep, KeptRuns<U>& kept) final {
    const auto& place = _rows.At(block);
    U usual;
    if (place.count >= kMostKeptRuns || !Usual(block, usual)) {
      return false;
    }
    uint64_t verdict[1];
    keep(&usual, 1, verdict);
    if ((verdict[0] & 1) != 0) {
      return false;
    }
    kept.size = 0;
    if (place.count != 0) {
      U room[kBlockRows + kRunsRoom];
      uint16_t after[kListRoom];
      TakeKept<U>(
        _values.Range(place.before, place.count, room), place.count, keep,
        [&](uint16_t* places) {
          _rows->List(block, place, places);
          for (size_t i = 0; i != place.count; ++i) {
            after[i] = static_cast<uint16_t>(places[i] + 1);
          }
          return &after[0];
        },
        kept);
    }
    return true;
  }

  void Describe(std::string& out) const final {
    out += "usual(";
    _inner->Describe(out);
    out += ", ";
    _values->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    U usual;
    if (Usual(block, usual)) {
      std::fill_n(out, rows.size(), usual);
    } else if (!_inner->ReadFew(block, rows, out)) {
      return false;
    }
    _rows.FindMembers(block, rows, [&](size_t i, size_t before) {
      const size_t at = _rows.At(block).before + before;
      out[i] = _values.Block(at / kBlockRows)[at % kBlockRows];
    });
    return true;
  }

  NumbersPtr<U> Open(PartCursor& in, size_t size, U bias) {
    _rows.Open(in, size);
    return OpenNumbers<U>(in, _rows->Size(), bias);
  }

  RowSetWalk _rows;
  NumberCursor<U> _values;
  NumbersPtr<U> _inner;
};

template<typename U, typename W>
class ScaleNumbers final : public Numbers<U> {
 public:
  ScaleNumbers(PartCursor& in, size_t size, U bias) : Numbers<U>{size} {
    _least = static_cast<U>(in.ReadVarint());
    _base = static_cast<U>(_least + bias);
    _factor = static_cast<U>(in.ReadVarint());
    _inner = OpenNumbers<W>(in, size);
    _list = {.size = _inner->List().size, .end = in.Position()};
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    alignas(64) W values[kBlockRows];
    _inner->Read(block, values);
    ForRows(rows, [out, from = &values[0], base = _base,
                   factor = _factor](size_t i) IRS_FORCE_INLINE {
      out[i] = static_cast<U>(base + static_cast<U>(from[i]) * factor);
    });
  }

  U At(size_t index) final { return ValueOf(_inner->At(index)); }

  size_t AloneRows() const noexcept final { return _inner->AloneRows(); }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _inner->Prefetch(block, row);
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    ValueRange<W> inner;
    if (!_inner->Bounds(block, inner)) {
      return false;
    }
    const auto from = static_cast<U>(static_cast<U>(inner.least) * _factor);
    const auto rise =
      static_cast<unsigned __int128>(inner.most - inner.least) * _factor;
    range = RangeUpTo(static_cast<U>(_least + from), rise,
                      static_cast<U>(_base - _least));
    return true;
  }

  bool Within(size_t block, const ValueRange<U>& range, uint64_t* mask) final {
    const auto bias = static_cast<U>(_base - _least);
    const auto from = static_cast<U>(range.least - bias);
    const auto to = static_cast<U>(range.most - bias);
    const U below = from > _least ? static_cast<U>(from - _least) : U{0};
    const uint64_t first =
      uint64_t{below} / _factor + (below % _factor != 0 ? 1 : 0);
    const uint64_t last =
      to >= _least ? static_cast<U>(to - _least) / _factor : 0;
    constexpr uint64_t kMost = std::numeric_limits<W>::max();
    if (to < _least || first > last || first > kMost) {
      std::fill_n(mask, kMaskWords, 0);
      return true;
    }
    return _inner->Within(
      block, {static_cast<W>(first), static_cast<W>(std::min(last, kMost))},
      mask);
  }

  void Nulls(size_t block, uint64_t* mask) final { _inner->Nulls(block, mask); }

  size_t SameUntil(size_t index) final { return _inner->SameUntil(index); }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final {
    ScratchVector<W> values(_list.size);
    _inner->ReadList(values.data());
    absl::c_transform(values, out, [&](W value) { return ValueOf(value); });
  }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, "scale", uint64_t{_factor}, "(");
    _inner->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    W values[kFewRows];
    TakeFew(*_inner, block, rows, values);
    for (size_t i = 0; i != rows.size(); ++i) {
      out[i] = ValueOf(values[i]);
    }
    return true;
  }

  U ValueOf(W value) const noexcept {
    return static_cast<U>(_base + static_cast<U>(value) * _factor);
  }

  size_t KnownRuns(size_t block, uint64_t* starts, U* values) final {
    W stored[kBlockRows + kRunsRoom];
    const size_t runs = _inner->Runs(block, starts, stored);
    for (size_t i = 0; i != runs; ++i) {
      values[i] = ValueOf(stored[i]);
    }
    return runs;
  }

  U _least = 0;
  U _base = 0;
  U _factor = 0;
  ValueList _list;
  NumbersPtr<W> _inner;
};

template<typename U>
class StrideNumbers final : public Numbers<U> {
 public:
  StrideNumbers(PartCursor& in, size_t size, bool rising, U bias)
    : Numbers<U>{size}, _bias{bias}, _rising{rising} {
    _stride = size_t{in.ReadByte()} + 1;
    _least = static_cast<U>(in.ReadVarint());
    _firsts.Open(in, BlocksOf(size) * _stride);
    _steps = OpenNumbers<U>(in, size);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    if (Repeats(block)) {
      uint64_t starts[kMaskWords];
      U values[kBlockRows + kRunsRoom];
      const size_t count = ListRuns(block, starts, values) - 1;
      if (PaysToExpand(count, rows)) {
        ExpandRuns(starts, values, rows, out);
      } else {
        uint16_t places[kListRoom];
        ListMask(starts, kMaskWords, places);
        FillRuns(places, values, count, rows, out);
      }
      return;
    }
    U firsts[kMostStride];
    ReadFirsts(block, rows, firsts);
    if (U step; EvenSteps(block, step)) {
      FillStride(firsts, _stride, step, rows, out);
      return;
    }
    if (_stride == 1) {
      _steps->Read(block, out);
      out[0] = 0;
      AddUp(out, rows, _least, static_cast<U>(firsts[0] - _least), out);
      return;
    }
    alignas(64) U steps[kBlockRows];
    _steps->Read(block, steps);
    AddUpStride(firsts, _stride, steps, _least, rows, out);
  }

  U At(size_t index) final {
    alignas(64) U values[kBlockRows];
    Read(index / kBlockRows, values);
    return values[index % kBlockRows];
  }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _steps->Prefetch(block, row);
  }

  size_t SameUntil(size_t index) final {
    const size_t block = index / kBlockRows;
    const size_t from = index % kBlockRows + 1;
    if (from == kBlockRows || !Repeats(block)) {
      return index + 1;
    }
    uint64_t starts[kMaskWords];
    U values[kBlockRows + kRunsRoom];
    ListRuns(block, starts, values);
    return std::min(block * kBlockRows + NextSetBit(starts, from, kMaskWords),
                    this->Size());
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    return _rising &&
           BoundsOfRising(_firsts, block, this->Size(), _bias, range);
  }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, "stride", _stride, "(");
    _steps->Describe(out);
    out += ")";
  }

 private:
  bool Repeats(size_t block) {
    U usual;
    return _stride == 1 && _steps->Usual(block, usual) &&
           static_cast<U>(usual + _least) == 0;
  }

  size_t ListRuns(size_t block, uint64_t* starts, U* values) {
    U steps[kBlockRows + kRunsRoom];
    const size_t others = _steps->Others(block, starts, steps);
    const size_t passed = starts[0] & 1;
    starts[0] &= ~uint64_t{1};
    values[0] = static_cast<U>(_firsts[block] + _bias);
    AddUp(steps + passed, others - passed, _least, values[0], values + 1);
    return others + 1 - passed;
  }

  size_t KnownRuns(size_t block, uint64_t* starts, U* values) final {
    return Repeats(block) ? ListRuns(block, starts, values) : 0;
  }

  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    if (!Repeats(block)) {
      U step;
      if (!EvenSteps(block, step)) {
        return false;
      }
      U firsts[kMostStride];
      ReadFirsts(block, RowsOf(block, this->Size()), firsts);
      const auto stride = static_cast<uint32_t>(_stride);
      for (size_t i = 0; i != rows.size(); ++i) {
        const uint32_t row = rows[i];
        out[i] = static_cast<U>(firsts[row % stride] + row / stride * step);
      }
      return true;
    }
    uint64_t starts[kMaskWords];
    U values[kBlockRows + kRunsRoom];
    const size_t count = ListRuns(block, starts, values) - 1;
    uint16_t places[kListRoom];
    ListMask(starts, kMaskWords, places);
    PickFromRuns(places, values, count, rows, out);
    return true;
  }

  bool EvenSteps(size_t block, U& step) {
    ValueRange<U> range;
    if (!_steps->Bounds(block, range) || range.least != range.most) {
      return false;
    }
    step = static_cast<U>(range.least + _least);
    return true;
  }

  void ReadFirsts(size_t block, size_t rows, U* out) const noexcept {
    for (size_t i = 0; i != std::min(rows, _stride); ++i) {
      out[i] = static_cast<U>(_firsts[block * _stride + i] + _bias);
    }
  }

  size_t _stride = 0;
  U _least = 0;
  PackedLine _firsts;
  NumbersPtr<U> _steps;
  U _bias;
  bool _rising;
};

template<typename U, typename S>
class BesideNumbers final : public Numbers<U> {
 public:
  BesideNumbers(PartCursor& in, size_t size, U bias) : Numbers<U>{size} {
    auto there = in.TakeInSource();
    _source = OpenNumbers<S>(there, size);
    _distance = OpenNumbers<U>(in, size, bias);
  }

  void Read(size_t block, U* out) final {
    alignas(64) S from[kBlockRows];
    _source->Read(block, from);
    _distance->Read(block, out);
    for (size_t i = 0; i != RowsOf(block, this->Size()); ++i) {
      out[i] = static_cast<U>(out[i] + static_cast<U>(from[i]));
    }
  }

  U At(size_t index) final {
    return static_cast<U>(_distance->At(index) +
                          static_cast<U>(_source->At(index)));
  }

  size_t AloneRows() const noexcept final {
    return std::min(_source->AloneRows(), _distance->AloneRows());
  }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _source->Prefetch(block, row);
    _distance->Prefetch(block, row);
  }

  void Describe(std::string& out) const final {
    out += "beside(";
    _distance->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    S from[kFewRows];
    TakeFew(*_source, block, rows, from);
    TakeFew(*_distance, block, rows, out);
    for (size_t i = 0; i != rows.size(); ++i) {
      out[i] = static_cast<U>(out[i] + static_cast<U>(from[i]));
    }
    return true;
  }

  NumbersPtr<S> _source;
  NumbersPtr<U> _distance;
};

template<typename U, typename C>
class ListNumbers final : public Numbers<U> {
 public:
  ListNumbers(PartCursor& in, size_t size, U bias)
    : Numbers<U>{size}, _entries{Open(in, size, bias)} {
    _index = OpenNumbers<C>(in, size);
  }

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const size_t first = _ends[block];
    U entries[kBlockRows];
    alignas(64) C index[kBlockRows];
    _entries.Copy(first, _ends[block + 1] - first, entries);
    _index->Read(block, index);
    for (size_t i = 0; i != rows; ++i) {
      out[i] = entries[index[i]];
    }
  }

  U At(size_t index) final {
    return _entries->At(_ends[index / kBlockRows] + _index->At(index));
  }

  size_t AloneRows() const noexcept final {
    return std::min<size_t>(_index->AloneRows(), 1);
  }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _index->Prefetch(block, row);
  }

  void Nulls(size_t block, uint64_t* mask) final { _index->Nulls(block, mask); }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final { ReadListed(_entries, out); }

  void Describe(std::string& out) const final {
    out += "lists(";
    _entries->Describe(out);
    out += ", ";
    _index->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    C index[kFewRows];
    TakeFew(*_index, block, rows, index);
    const size_t first = _ends[block];
    for (size_t i = 0; i != rows.size(); ++i) {
      const size_t at = first + index[i];
      out[i] = _entries.Block(at / kBlockRows)[at % kBlockRows];
    }
    return true;
  }

  NumbersPtr<U> Open(PartCursor& in, size_t size, U bias) {
    const size_t blocks = BlocksOf(size);
    _ends.Open(in, blocks + 1);
    CheckPart(_ends[blocks] <= size);
    return OpenListed<U>(in, _ends[blocks], bias, _list);
  }

  ValueList _list;
  PackedLine _ends;
  NumberCursor<U> _entries;
  NumbersPtr<C> _index;
};

template<typename U>
class RunAtNumbers final : public Numbers<U> {
 public:
  RunAtNumbers(PartCursor& in, size_t size, bool shared, U bias)
    : Numbers<U>{size},
      _shared{shared},
      _starts{shared ? OpenShared(in, size) : OpenStarts(in, size)},
      _values{OpenListed<U>(in, _runs, bias, _list)} {}

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const size_t first = _before[block];
    const size_t more = _before[block + 1] - first;
    uint16_t starts[kBlockRows];
    U values[kBlockRows + kRunsRoom];
    ReadStarts(block, first, more, rows, starts);
    _values.Copy(first, more + 1, values);
    if (PaysToExpand(more, rows)) {
      uint64_t mask[kMaskWords + 1] = {};
      FlipRows(starts, more, 0, mask);
      ExpandRuns(mask, values, rows, out);
      return;
    }
    FillRuns(starts, values, more, rows, out);
  }

  U At(size_t index) final { return _values->At(RunOf(index)); }

  size_t AloneRows() const noexcept final { return 0; }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final { ReadListed(_values, out); }

  size_t SameUntil(size_t index) final {
    const size_t next = RunOf(index) + 1;
    return next == _runs ? this->Size() : _starts->At(next);
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    const size_t run = _before[block + 1];
    const size_t more = run - _before[block];
    if (more > 1) {
      return false;
    }
    if (more == 1) {
      uint32_t start;
      _starts.Copy(run, 1, &start);
      if (start != block * kBlockRows) {
        return false;
      }
    }
    range.least = range.most =
      _values.Block(run / kBlockRows)[run % kBlockRows];
    return true;
  }

  bool Within(size_t block, const ValueRange<U>& range, uint64_t* mask) final {
    return Filter(block, 0, KeepWithin<U>{range}, mask);
  }

  bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
              uint64_t* mask) final {
    const size_t rows = RowsOf(block, this->Size());
    const size_t first = _before[block];
    const size_t more = _before[block + 1] - first;
    if (more * 4 > rows) {
      return false;
    }
    U room[kBlockRows + kRunsRoom];
    uint64_t kept[kMaskWords + 1];
    keep(_values.Range(first, more + 1, room), more + 1, kept);
    if (!KeepAlike(more + 1, kept, rows, mask)) {
      uint16_t starts[kBlockRows];
      ReadStarts(block, first, more, rows, starts);
      KeepRuns(starts, more, kept, rows, mask);
    }
    return true;
  }

  bool FilterRuns(size_t block, KeepValues<U> keep, KeptRuns<U>& kept) final {
    const size_t rows = RowsOf(block, this->Size());
    const size_t first = _before[block];
    const size_t more = _before[block + 1] - first;
    if (more * 4 > rows) {
      return false;
    }
    U room[kBlockRows + kRunsRoom];
    TakeKept<U>(
      _values.Range(first, more + 1, room), more + 1, keep,
      [&](uint16_t* bounds) {
        bounds[0] = 0;
        ReadStarts(block, first, more, rows, bounds + 1);
        bounds[more + 1] = static_cast<uint16_t>(rows);
        return bounds + 1;
      },
      kept);
    return true;
  }

  void Describe(std::string& out) const final {
    out += _shared ? "shared runs(" : "runs(";
    if (!_shared) {
      _starts->Describe(out);
      out += ": ";
    }
    _values->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    const size_t first = _before[block];
    const size_t more = _before[block + 1] - first;
    if (more > kMostWalked) {
      return false;
    }
    U room[kMostWalked + 1];
    uint16_t starts[kListRoom];
    ReadStarts(block, first, more, RowsOf(block, this->Size()), starts);
    PickFromRuns(starts, _values.Range(first, more + 1, room), more, rows, out);
    return true;
  }

  size_t RunOf(size_t index) {
    const size_t block = index / kBlockRows;
    size_t low = _before[block];
    size_t high = _before[block + 1];
    while (low != high) {
      const size_t middle = low + (high - low + 1) / 2;
      if (_starts->At(middle) <= index) {
        low = middle;
      } else {
        high = middle - 1;
      }
    }
    return low;
  }

  size_t KnownRuns(size_t block, uint64_t* starts, U* values) final {
    const size_t size = RowsOf(block, this->Size());
    const size_t first = _before[block];
    size_t more = _before[block + 1] - first;
    uint16_t rows[kBlockRows];
    ReadStarts(block, first, more, size, rows);
    while (more != 0 && rows[more - 1] == size) {
      --more;
    }
    FlipRows(rows, more, 0, starts);
    return ReadRuns(_values, first, more, starts, values);
  }

  void ReadStarts(size_t block, size_t first, size_t more, size_t rows,
                  uint16_t* starts) {
    uint32_t room[kBlockRows];
    const auto* const in_part = _starts.Range(first + 1, more, room);
    const auto before = static_cast<uint32_t>(block * kBlockRows);
    const auto last = static_cast<uint32_t>(rows);
    for (size_t run = 0; run != more; ++run) {
      starts[run] =
        static_cast<uint16_t>(std::min(in_part[run] - before, last));
    }
  }

  NumbersPtr<uint32_t> OpenShared(PartCursor& in, size_t size) {
    auto there = in.TakeInSource();
    return OpenStarts(there, size);
  }

  NumbersPtr<uint32_t> OpenStarts(PartCursor& in, size_t size) {
    const size_t blocks = BlocksOf(size);
    _before.Open(in, blocks + 1);
    CheckPart(_before[blocks] < size);
    _runs = _before[blocks] + 1;
    return OpenNumbers<uint32_t>(in, _runs);
  }

  bool _shared;
  ValueList _list;
  PackedLine _before;
  size_t _runs = 0;
  NumberCursor<uint32_t> _starts;
  NumberCursor<U> _values;
};

template<typename U>
class TupleNumbers final : public Numbers<U> {
 public:
  TupleNumbers(PartCursor& in, size_t size, U bias)
    : Numbers<U>{size}, _symbols{Open(in, size, bias)} {}

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    const size_t count = (rows + _arity - 1) / _arity;
    const U* table = _table.Entries();
    uint16_t symbols[kBlockRows];
    _symbols.Copy(block * (kBlockRows / _arity), count, symbols);
    if (_arity == 2) {
      Expand<2>(table, symbols, count, out);
    } else if (_arity == 4) {
      Expand<4>(table, symbols, count, out);
    } else {
      Expand<8>(table, symbols, count, out);
    }
  }

  U At(size_t index) final {
    return _table.At(size_t{_symbols->At(index / _arity)} * _arity +
                     index % _arity);
  }

  size_t AloneRows() const noexcept final { return 1; }

  void Prefetch(size_t block, size_t row) const noexcept final {
    const size_t at = block * (kBlockRows / _arity) + row / _arity;
    _symbols->Prefetch(at / kBlockRows, at % kBlockRows);
  }

  ValueList List() const noexcept final {
    return 2 * _list.size <= this->Size() ? _list : ValueList{};
  }

  void ReadList(U* out) final {
    std::copy_n(_table.Entries(), _list.size, out);
  }

  bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
              uint64_t* mask) final {
    if (_kept.empty()) {
      Judge(keep);
    }
    const size_t rows = RowsOf(block, this->Size());
    const size_t count = (rows + _arity - 1) / _arity;
    uint16_t room[kBlockRows];
    const auto* const symbols =
      _symbols.Range(block * (kBlockRows / _arity), count, room);
    std::array<std::array<uint64_t, kMaskWords / 2>, 8> places{};
    for (size_t place = 0; place != _arity; ++place) {
      _kept[place].Mask(symbols, count, places[place].data());
    }
    if (_arity == 2) {
      Interleave<2>(places, mask);
    } else if (_arity == 4) {
      Interleave<4>(places, mask);
    } else {
      Interleave<8>(places, mask);
    }
    ClearFrom(rows, mask);
    return true;
  }

  void Describe(std::string& out) const final {
    absl::StrAppend(&out, "tuples", _arity, "x", _table.Size() / _arity, "(");
    _table.Stored().Describe(out);
    out += ", ";
    _symbols->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    const size_t first = block * (kBlockRows / _arity);
    for (size_t i = 0; i != rows.size(); ++i) {
      const size_t at = first + rows[i] / _arity;
      const size_t symbol = _symbols.Block(at / kBlockRows)[at % kBlockRows];
      out[i] = _table.At(symbol * _arity + rows[i] % _arity);
    }
    return true;
  }

  template<size_t kArity>
  static void Expand(const U* table, const uint16_t* symbols, size_t count,
                     U* out) noexcept {
    for (size_t i = 0; i != count; ++i) {
      __builtin_memcpy_inline(out + i * kArity,
                              table + size_t{symbols[i]} * kArity,
                              kArity * sizeof(U));
    }
  }

  void Judge(KeepValues<U> keep) {
    const size_t entries = _table.Size();
    const size_t symbols = entries / _arity;
    std::vector<uint64_t> kept(entries / 64 + 1);
    keep(_table.Entries(), entries, kept.data());
    _kept.resize(_arity);
    for (size_t place = 0; place != _arity; ++place) {
      std::vector<uint64_t> of_place(symbols / 64 + 1);
      for (size_t symbol = 0; symbol != symbols; ++symbol) {
        const size_t at = symbol * _arity + place;
        of_place[symbol / 64] |= (kept[at / 64] >> at % 64 & 1) << symbol % 64;
      }
      _kept[place].Set(std::move(of_place), symbols);
    }
  }

  template<size_t kArity>
  static constexpr uint64_t Spread(uint64_t bits) noexcept {
    for (size_t size = 32 / kArity; size != 0; size /= 2) {
      const uint64_t block = (uint64_t{1} << size) - 1;
      uint64_t blocks = 0;
      for (size_t at = 0; at < 64; at += size * kArity) {
        blocks |= block << at;
      }
      bits = (bits | bits << size * (kArity - 1)) & blocks;
    }
    return bits;
  }

  template<size_t kArity>
  static void Interleave(
    const std::array<std::array<uint64_t, kMaskWords / 2>, 8>& places,
    uint64_t* mask) noexcept {
    constexpr size_t kInWord = 64 / kArity;
    constexpr uint64_t kPart = (uint64_t{1} << kInWord) - 1;
    for (size_t word = 0; word != kMaskWords; ++word) {
      const size_t from = word * kInWord;
      uint64_t bits = 0;
      for (size_t place = 0; place != kArity; ++place) {
        bits |= Spread<kArity>(places[place][from / 64] >> from % 64 & kPart)
                << place;
      }
      mask[word] = bits;
    }
  }

  NumbersPtr<uint16_t> Open(PartCursor& in, size_t size, U bias) {
    const unsigned log2 = in.ReadByte();
    const size_t entries = in.ReadVarint();
    CheckPart(log2 >= 1 && log2 <= 3 && entries < size + (size_t{1} << log2));
    _arity = size_t{1} << log2;
    _list = {.size = entries, .begin = in.Position()};
    _table.Open(in, entries, bias);
    _list.end = in.Position();
    return OpenNumbers<uint16_t>(in, (size + _arity - 1) / _arity);
  }

  size_t _arity = 0;
  ValueList _list;
  NumberTable<U> _table;
  std::vector<KeptEntries> _kept;
  NumberCursor<uint16_t> _symbols;
};

template<typename U, typename W>
class DecimalNumbers final : public Numbers<U> {
 public:
  using Float = std::conditional_t<sizeof(U) == 8, double, float>;

  DecimalNumbers(PartCursor& in, size_t size) : Numbers<U>{size} {
    const byte_type head = in.ReadByte();
    if (head == kDivisor) {
      _step.form = DecimalForm::Divisor;
      _step.divisor = static_cast<double>(in.ReadVarint());
    } else {
      _step.exponent = head;
      _step.factor = in.ReadByte();
      CheckPart(_step.exponent < kPowers.size() &&
                _step.factor < kPowers.size());
    }
    _base = in.ReadFixed<int64_t>();
    _inner = OpenNumbers<W>(in, size);
    _list = {.size = _inner->List().size, .end = in.Position()};
  }

  static constexpr byte_type kDivisor = 0xFF;

  void Read(size_t block, U* out) final {
    const size_t rows = RowsOf(block, this->Size());
    alignas(64) W values[kBlockRows];
    _inner->Read(block, values);
    if (_step.form == DecimalForm::Divisor) {
      ForRows(rows, [out, from = &values[0], base = _base,
                     divisor = _step.divisor](size_t i) IRS_FORCE_INLINE {
        out[i] =
          std::bit_cast<U>(static_cast<Float>(Whole(from[i], base) / divisor));
      });
    } else {
      ForRows(
        rows,
        [out, from = &values[0], base = _base, factor = kPowers[_step.factor],
         inverse = kInversePowers[_step.exponent]](size_t i) IRS_FORCE_INLINE {
          out[i] = std::bit_cast<U>(
            static_cast<Float>(Whole(from[i], base) * factor * inverse));
        });
    }
  }

  U At(size_t index) final { return ValueOf(_inner->At(index)); }

  size_t AloneRows() const noexcept final { return _inner->AloneRows(); }

  void Prefetch(size_t block, size_t row) const noexcept final {
    _inner->Prefetch(block, row);
  }

  bool Bounds(size_t block, ValueRange<U>& range) final {
    ValueRange<W> inner;
    if (!_inner->Bounds(block, inner) || inner.least != inner.most) {
      return false;
    }
    range.least = range.most = ValueOf(inner.least);
    return true;
  }

  void Nulls(size_t block, uint64_t* mask) final { _inner->Nulls(block, mask); }

  size_t SameUntil(size_t index) final { return _inner->SameUntil(index); }

  ValueList List() const noexcept final { return _list; }

  void ReadList(U* out) final {
    ScratchVector<W> values(_list.size);
    _inner->ReadList(values.data());
    absl::c_transform(values, out, [&](W value) { return ValueOf(value); });
  }

  void Describe(std::string& out) const final {
    if (_step.form == DecimalForm::Divisor) {
      absl::StrAppend(&out, "ratio", _step.divisor, "(");
    } else {
      absl::StrAppend(&out, "dec", _step.exponent - _step.factor, "(");
    }
    _inner->Describe(out);
    out += ")";
  }

 private:
  bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) final {
    W values[kFewRows];
    TakeFew(*_inner, block, rows, values);
    for (size_t i = 0; i != rows.size(); ++i) {
      out[i] = ValueOf(values[i]);
    }
    return true;
  }

  size_t KnownRuns(size_t block, uint64_t* starts, U* values) final {
    W stored[kBlockRows + kRunsRoom];
    const size_t runs = _inner->Runs(block, starts, stored);
    for (size_t i = 0; i != runs; ++i) {
      values[i] = ValueOf(stored[i]);
    }
    return runs;
  }

  U ValueOf(W value) const noexcept {
    return std::bit_cast<U>(DecimalValue<Float>(
      _step, static_cast<double>(_base + static_cast<int64_t>(value))));
  }

  IRS_FORCE_INLINE static double Whole(W value, int64_t base) noexcept {
    constexpr int64_t kMagic = 0x4338000000000000;
    return std::bit_cast<double>(base + static_cast<int64_t>(value) + kMagic) -
           std::bit_cast<double>(kMagic);
  }

  DecimalStep _step;
  int64_t _base = 0;
  ValueList _list;
  NumbersPtr<W> _inner;
};

}  // namespace

template<typename U>
NumbersPtr<U> OpenNumbers(PartCursor& in, size_t size, U bias) {
  const byte_type head = in.ReadByte();
  const auto kind = static_cast<NumberKind>(head & 0xF);
  const unsigned word = head >> 4 & 3;
  const unsigned other = head >> 6;
  switch (kind) {
    case NumberKind::Line:
      return std::make_unique<LineNumbers<U>>(in, size, bias);
    case NumberKind::Packed:
      return WithWord<U>(word, [&]<typename W> -> NumbersPtr<U> {
        return std::make_unique<PackedNumbers<U, W>>(in, size, other != 0,
                                                     bias);
      });
    case NumberKind::Delta:
      return WithWord<U>(word, [&]<typename W> -> NumbersPtr<U> {
        return std::make_unique<DeltaNumbers<U, W>>(in, size, (other & 1) != 0,
                                                    (other & 2) != 0, bias);
      });
    case NumberKind::Bins:
      return WithWord<U>(word, [&]<typename W> -> NumbersPtr<U> {
        return std::make_unique<BinNumbers<U, W, false>>(in, size, bias);
      });
    case NumberKind::DeltaBins:
      return WithWord<U>(word, [&]<typename W> -> NumbersPtr<U> {
        return std::make_unique<BinNumbers<U, W, true>>(in, size, bias);
      });
    case NumberKind::Runs:
      return std::make_unique<RunNumbers<U>>(in, size, other != 0, bias);
    case NumberKind::Dictionary:
      return WithWord<uint64_t>(word, [&]<typename C> -> NumbersPtr<U> {
        return std::make_unique<DictionaryNumbers<U, C>>(
          in, size, static_cast<DictionaryUse>(other), bias);
      });
    case NumberKind::Cut:
      return WithWord<U>(word, [&]<typename H> {
        return WithWord<U>(other, [&]<typename L> -> NumbersPtr<U> {
          return std::make_unique<CutNumbers<U, H, L>>(in, size, bias);
        });
      });
    case NumberKind::Patch:
      return std::make_unique<PatchNumbers<U>>(in, size, bias);
    case NumberKind::Scale:
      return WithWord<U>(word, [&]<typename W> -> NumbersPtr<U> {
        return std::make_unique<ScaleNumbers<U, W>>(in, size, bias);
      });
    case NumberKind::Stride:
      return std::make_unique<StrideNumbers<U>>(in, size, other != 0, bias);
    case NumberKind::Lists:
      return WithWord<uint16_t>(word, [&]<typename C> -> NumbersPtr<U> {
        return std::make_unique<ListNumbers<U, C>>(in, size, bias);
      });
    case NumberKind::RunsAt:
      return std::make_unique<RunAtNumbers<U>>(in, size, other != 0, bias);
    case NumberKind::Tuples:
      return std::make_unique<TupleNumbers<U>>(in, size, bias);
    case NumberKind::Decimal:
      if constexpr (sizeof(U) >= sizeof(float)) {
        return WithWord<uint64_t>(word, [&]<typename W> -> NumbersPtr<U> {
          return std::make_unique<DecimalNumbers<U, W>>(in, size);
        });
      }
      PartErrors::Throw("its numbers are wider than their type");
    case NumberKind::Elsewhere: {
      if (other != 0) {
        return WithWord<uint64_t>(word, [&]<typename S> -> NumbersPtr<U> {
          return std::make_unique<BesideNumbers<U, S>>(in, size, bias);
        });
      }
      auto there = in.TakeInSource();
      const auto base = static_cast<U>(in.ReadVarint());
      return OpenNumbers<U>(there, size, static_cast<U>(bias - base));
    }
  }
  SDB_UNREACHABLE();
}

template<typename U>
size_t Numbers<U>::Runs(size_t block, uint64_t* starts, U* values) {
  constexpr size_t kWord = 64;
  std::fill_n(starts, kMaskWords, 0);
  if (const size_t runs = KnownRuns(block, starts, values)) {
    return runs;
  }
  const size_t rows = RowsOf(block, _size);
  U stored[1 + kBlockRows];
  Read(block, stored + 1);
  stored[0] = stored[1];
  size_t runs = 0;
  values[runs++] = stored[1];
  for (size_t first = 0; first < rows; first += kWord) {
    const auto* const here = stored + 1 + first;
    const uint64_t word =
      Differences(here, here - 1, std::min(kWord, rows - first));
    starts[first / kWord] = word;
    ForEachSetBit(
      word, [&](uint32_t row) IRS_FORCE_INLINE { values[runs++] = here[row]; });
  }
  return runs;
}

template<typename U>
void NumberCursor<U>::Copy(size_t first, size_t count, U* out) {
  while (count != 0) {
    const size_t block = first / kBlockRows;
    const size_t at = first % kBlockRows;
    const size_t n = std::min(count, kBlockRows - at);
    if (n == kBlockRows && block != _block) {
      _numbers->Read(block, out);
    } else {
      std::copy_n(Block(block) + at, n, out);
    }
    out += n;
    first += n;
    count -= n;
  }
}

#define IRS_NUMBERS_OF(U)                                        \
  template NumbersPtr<U> OpenNumbers<U>(PartCursor&, size_t, U); \
  template class NumberCursor<U>;                                \
  template size_t Numbers<U>::Runs(size_t, uint64_t*, U*);

IRS_NUMBERS_OF(uint8_t)
IRS_NUMBERS_OF(uint16_t)
IRS_NUMBERS_OF(uint32_t)
IRS_NUMBERS_OF(uint64_t)

#undef IRS_NUMBERS_OF

}  // namespace irs::encoding
