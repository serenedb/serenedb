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

#include "iresearch/utils/encoding/bin_table.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <type_traits>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/lane_bits.hpp"
#include "iresearch/utils/encoding/lane_reader.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

using simd::U32x8;
using simd::U8x16;

inline constexpr size_t kMostRows = bitpack::kBlockValues;

template<typename U>
class PlainLows {
 public:
  static constexpr size_t kSize = std::min<size_t>(32 / sizeof(U), 16);
  using V = simd::Vec<U, kSize>;

  explicit PlainLows(const U* lows) noexcept : _lows{lows} {
    if constexpr (sizeof(U) <= sizeof(uint16_t)) {
      for (size_t part = 0; part != sizeof(U); ++part) {
        for (size_t bin = 0; bin != kMostBins; ++bin) {
          _bytes[part][bin] = static_cast<uint8_t>(lows[bin] >> 8 * part);
        }
      }
    }
  }

  IRS_FORCE_INLINE V At(const uint8_t* ids) const noexcept {
    if constexpr (sizeof(U) == sizeof(uint8_t)) {
      return simd::Lookup16(_bytes[0], simd::Load<U8x16>(ids));
    } else if constexpr (sizeof(U) == sizeof(uint16_t)) {
      const auto id = simd::Load<U8x16>(ids);
      return __builtin_convertvector(simd::Lookup16(_bytes[0], id), V) |
             __builtin_convertvector(simd::Lookup16(_bytes[1], id), V) << 8;
    } else if constexpr (sizeof(U) == sizeof(uint32_t)) {
      const auto id =
        __builtin_convertvector(simd::Load<simd::U8x8>(ids), U32x8);
      const auto near = simd::Permute(simd::Load<U32x8>(_lows), id & 7);
      const auto far = simd::Permute(simd::Load<U32x8>(_lows + 8), id & 7);
      return id > 7 ? far : near;
    } else {
      return V{_lows[ids[0]], _lows[ids[1]], _lows[ids[2]], _lows[ids[3]]};
    }
  }

 private:
  const U* _lows;
  std::array<U8x16, 2> _bytes;
};

template<bool kAdd, typename U, typename In, typename Out>
void MoveByLowsPlain(const U* table, const uint8_t* ids, const In* in,
                     size_t count, Out* out) noexcept {
  using Lows = PlainLows<U>;
  using V = typename Lows::V;
  using To = simd::Vec<Out, Lows::kSize>;
  const Lows lows{table};
  for (size_t i = 0; i < count; i += Lows::kSize) {
    const auto from = __builtin_convertvector(
      (simd::Load<simd::Vec<In, Lows::kSize>>(in + i)), V);
    const auto low = lows.At(ids + i);
    const V moved = kAdd ? from + low : from - low;
    simd::Store(out + i, __builtin_convertvector(moved, To));
  }
}

#if defined(__x86_64__)
using lanes::Wide;
using lanes::WidenWide;

template<typename U>
class WideTable {
 public:
  template<typename V>
  IRS_TARGET_AVX512_VBMI2 explicit WideTable(const V* values) noexcept {
    alignas(64) std::array<U, std::max(kSize, kMostBins)> all{};
    std::copy_n(values, kMostBins, all.data());
    _near = lanes::LoadWide<U>(all.data());
    _far = lanes::LoadWide<U>(all.data() + all.size() - kSize);
  }

  IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE Wide<U> At(
    const Wide<U>& ids) const noexcept {
    const auto id = reinterpret_cast<__m512i>(ids);
    const auto near = reinterpret_cast<__m512i>(_near);
    if constexpr (sizeof(U) == sizeof(uint16_t)) {
      return reinterpret_cast<Wide<U>>(_mm512_permutexvar_epi16(id, near));
    } else if constexpr (sizeof(U) == sizeof(uint32_t)) {
      return reinterpret_cast<Wide<U>>(_mm512_permutexvar_epi32(id, near));
    } else {
      return reinterpret_cast<Wide<U>>(
        _mm512_permutex2var_epi64(near, id, reinterpret_cast<__m512i>(_far)));
    }
  }

  IRS_TARGET_AVX512_VBMI2 WideTable LowBits() const noexcept {
    auto masks = *this;
    masks._near = lanes::LowBitsWide<U>(_near);
    masks._far = lanes::LowBitsWide<U>(_far);
    return masks;
  }

 private:
  static constexpr size_t kSize = 64 / sizeof(U);

  Wide<U> _near;
  Wide<U> _far;
};

template<typename U, typename In>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline Wide<U> LoadAs(
  const In* from) noexcept {
  if constexpr (sizeof(In) == sizeof(U)) {
    return lanes::LoadWide<U>(from);
  } else {
    return __builtin_convertvector(
      (simd::Load<simd::Vec<In, 64 / sizeof(U)>>(from)), Wide<U>);
  }
}

template<bool kAdd, typename U, typename In, typename Out>
IRS_TARGET_AVX512_VBMI2 void MoveByLowsWide(const U* table, const uint8_t* ids,
                                            const In* in, size_t count,
                                            Out* out) noexcept {
  constexpr size_t kSize = 64 / sizeof(U);
  using To = simd::Vec<Out, kSize>;
  const WideTable<U> lows{table};
  for (size_t i = 0; i < count; i += kSize) {
    const auto from = LoadAs<U>(in + i);
    const auto low = lows.At(WidenWide<U>(ids + i));
    const Wide<U> moved = kAdd ? from + low : from - low;
    simd::Store(out + i, __builtin_convertvector(moved, To));
  }
}

template<size_t kPart, typename To, typename From>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline auto PartOf(
  const From& from) noexcept {
  constexpr size_t kLanes = std::min(simd::kLanes<From>, 64 / sizeof(To));
  constexpr size_t kParts = simd::kLanes<From> / kLanes;
  if constexpr (kParts == 1) {
    return __builtin_convertvector(from, simd::Vec<To, kLanes>);
  } else {
    using Part = simd::Vec<simd::Element<From>, kLanes>;
    const auto parts = std::bit_cast<std::array<Part, kParts>>(from);
    return __builtin_convertvector(parts[kPart], simd::Vec<To, kLanes>);
  }
}

template<typename V, typename To>
IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline void StoreFrom(
  const V& values, To base, To* out) noexcept {
  constexpr size_t kLanes = std::min(simd::kLanes<V>, 64 / sizeof(To));
  [&]<size_t... kPart>(
    std::index_sequence<kPart...>) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
    (simd::Store(out + kPart * kLanes, PartOf<kPart, To>(values) + base), ...);
  }(std::make_index_sequence<simd::kLanes<V> / kLanes>{});
}

template<typename Word, typename Value, typename To>
IRS_TARGET_AVX512_VBMI2 void ReadWide(const byte_type* in, size_t bit,
                                      const uint8_t* ids,
                                      const uint8_t* width_of,
                                      const Value* low_of, size_t rows,
                                      size_t wanted, To base,
                                      To* out) noexcept {
  constexpr size_t kSize = 64 / sizeof(Value);
  constexpr size_t kTogether = kWordLanes<Word>;
  const WideTable<Word> widths{width_of};
  const auto masks = widths.LowBits();
  const WideTable<Value> lows{low_of};
  lanes::LaneReader<Word> reader;
  reader.Open(in, bit, lanes::WidthsWide(ids, width_of, rows));
  for (size_t i = 0; i < wanted; i += kTogether) {
    const auto id = WidenWide<Word>(ids + i);
    const Wide<Word> rests = reader.Take(widths.At(id)) & masks.At(id);
    if constexpr (std::is_same_v<Word, Value>) {
      const Wide<Value> values = rests + lows.At(id);
      StoreFrom(values, base, out + i);
    } else {
      [&]<size_t... kPart>(std::index_sequence<kPart...>)
        IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
          const auto part =
            [&]<size_t kAt>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
              const size_t at = i + kAt * kSize;
              const Wide<Value> values =
                PartOf<kAt, Value>(rests) + lows.At(WidenWide<Value>(ids + at));
              StoreFrom(values, base, out + at);
            };
          (part.template operator()<kPart>(), ...);
        }(std::make_index_sequence<kTogether / kSize>{});
    }
  }
}
#endif

template<bool kAdd, typename U, typename In, typename Out>
void MoveByLows(const U* table, const uint8_t* ids, const In* in, size_t count,
                Out* out) noexcept {
#if defined(__x86_64__)
  if constexpr (sizeof(U) != sizeof(uint8_t)) {
    if (HasAvx512Vbmi2()) {
      MoveByLowsWide<kAdd>(table, ids, in, count, out);
      return;
    }
  }
#endif
  MoveByLowsPlain<kAdd>(table, ids, in, count, out);
}

template<typename U, typename F>
IRS_FORCE_INLINE void WithWord(unsigned widest, const F& f) noexcept {
  if constexpr (sizeof(U) == sizeof(uint64_t)) {
    if (widest > 32) {
      f.template operator()<uint64_t>();
      return;
    }
  }
  if constexpr (sizeof(U) >= sizeof(uint32_t)) {
    if (widest > 16) {
      f.template operator()<uint32_t>();
      return;
    }
  }
  f.template operator()<uint16_t>();
}

}  // namespace

template<typename U>
void BinTable<U>::Set(std::span<const U> lows,
                      std::span<const uint8_t> widths) noexcept {
  std::copy(lows.begin(), lows.end(), _lows.begin());
  std::copy(widths.begin(), widths.end(), _widths.begin());
  _widest = *std::max_element(widths.begin(), widths.end());
}

template<typename U>
void BinTable<U>::Pack(const U* values, const uint8_t* ids, size_t count,
                       byte_type* out, size_t bit) const noexcept {
  if (_widest == 0) {
    return;
  }
  WithWord<U>(_widest, [&]<typename Word> {
    alignas(64) std::array<Word, kMostRows + kWordLanes<Word>> rests;
    MoveByLows<false>(_lows.data(), ids, values, count, rests.data());
    PackLanes(rests.data(), ids, _widths.data(), count, out, bit);
  });
}

template<typename U>
void BinTable<U>::Unpack(const byte_type* in, size_t bit, size_t count,
                         size_t wanted, uint8_t* ids, U* out) const noexcept {
  WithWord<U>(_widest, [&]<typename Word> {
    alignas(64) std::array<Word, kMostRows + kWordLanes<Word>> rests;
    if (_widest == 0) {
      std::fill_n(rests.data(), wanted, Word{0});
    } else {
      UnpackLanes(in, bit, ids, _widths.data(), count, wanted, rests.data());
    }
    MoveByLows<true>(_lows.data(), ids, rests.data(), wanted, out);
  });
}

template<typename U>
bool BinTable<U>::ReadsAtOnce() const noexcept {
#if defined(__x86_64__)
  return _widest != 0 && HasAvx512Vbmi2();
#else
  return false;
#endif
}

template<typename U>
template<typename To>
void BinTable<U>::Read(const byte_type* in, size_t bit, size_t rows,
                       uint8_t* ids, To base, To* out) const noexcept {
  if (rows % kLaneBytes == 0) {
    ReadRoomy(in, bit, rows, rows, ids, base, out);
    return;
  }
  alignas(64) std::array<To, kMostRows + kLaneBytes> room;
  ReadRoomy(in, bit, rows, rows, ids, base, room.data());
  std::copy_n(room.data(), rows, out);
}

template<typename U>
template<typename To>
void BinTable<U>::ReadRoomy(const byte_type* in, size_t bit, size_t rows,
                            size_t wanted, uint8_t* ids, To base,
                            To* out) const noexcept {
  SDB_ASSERT(ReadsAtOnce());
#if defined(__x86_64__)
  using Value = std::conditional_t<sizeof(U) == 1, uint16_t, U>;
  std::array<Value, kMostBins> lows;
  std::copy(_lows.begin(), _lows.end(), lows.begin());
  std::memset(ids + rows, lanes::kNoId, kLaneBytes);
  WithWord<Value>(_widest, [&]<typename Word> {
    ReadWide<Word>(in, bit, ids, _widths.data(), lows.data(), rows, wanted,
                   base, out);
  });
#endif
}

template class BinTable<uint8_t>;
template class BinTable<uint16_t>;
template class BinTable<uint32_t>;
template class BinTable<uint64_t>;
template void BinTable<uint16_t>::ReadRoomy(const byte_type*, size_t, size_t,
                                            size_t, uint8_t*, uint16_t,
                                            uint16_t*) const noexcept;
template void BinTable<uint8_t>::Read(const byte_type*, size_t, size_t,
                                      uint8_t*, uint8_t,
                                      uint8_t*) const noexcept;
template void BinTable<uint8_t>::Read(const byte_type*, size_t, size_t,
                                      uint8_t*, uint16_t,
                                      uint16_t*) const noexcept;
template void BinTable<uint8_t>::Read(const byte_type*, size_t, size_t,
                                      uint8_t*, uint32_t,
                                      uint32_t*) const noexcept;
template void BinTable<uint8_t>::Read(const byte_type*, size_t, size_t,
                                      uint8_t*, uint64_t,
                                      uint64_t*) const noexcept;
template void BinTable<uint16_t>::Read(const byte_type*, size_t, size_t,
                                       uint8_t*, uint16_t,
                                       uint16_t*) const noexcept;
template void BinTable<uint16_t>::Read(const byte_type*, size_t, size_t,
                                       uint8_t*, uint32_t,
                                       uint32_t*) const noexcept;
template void BinTable<uint16_t>::Read(const byte_type*, size_t, size_t,
                                       uint8_t*, uint64_t,
                                       uint64_t*) const noexcept;
template void BinTable<uint32_t>::Read(const byte_type*, size_t, size_t,
                                       uint8_t*, uint32_t,
                                       uint32_t*) const noexcept;
template void BinTable<uint32_t>::Read(const byte_type*, size_t, size_t,
                                       uint8_t*, uint64_t,
                                       uint64_t*) const noexcept;
template void BinTable<uint64_t>::Read(const byte_type*, size_t, size_t,
                                       uint8_t*, uint64_t,
                                       uint64_t*) const noexcept;

}  // namespace irs::encoding
