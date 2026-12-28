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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/bitpack.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::codecs::numeric {

template<typename U>
using LaneRow = bitpack::Row<LaneWord<U>, kLanes<U>>;

inline constexpr size_t kUnrolledVectors = 64;

template<typename U, size_t kVector>
inline constexpr size_t kStepLanes =
  std::min<size_t>(kLanes<U>, kUnrolledVectors / (8 * sizeof(LaneWord<U>)) *
                                kVector / sizeof(LaneWord<U>));

template<typename U, unsigned W, size_t kVector>
inline constexpr size_t kUnpackLanes =
  sizeof(U) == sizeof(uint8_t) ? kLanes<U>
  : sizeof(U) == sizeof(uint64_t) && W <= 32
    ? std::max(kStepLanes<U, kVector>, ABSL_CACHELINE_SIZE / sizeof(U))
    : kStepLanes<U, kVector>;

template<typename U>
inline constexpr unsigned kStackRows = sizeof(LaneWord<U>) / sizeof(U);

template<typename U>
inline constexpr unsigned kStacks = kBlockValues / kLanes<U> / kStackRows<U>;

template<typename U, unsigned W, size_t kVector>
IRS_FORCE_INLINE void PackLaneRows(const U* IRS_RESTRICT in,
                                   LaneWord<U>* IRS_RESTRICT out,
                                   U base) noexcept {
  constexpr size_t kChunk = kStepLanes<U, kVector>;
  using Row = bitpack::Row<LaneWord<U>, kChunk>;
  for (size_t lane = 0; lane != kLanes<U>; lane += kChunk) {
    bitpack::PackRows<LaneWord<U>, kChunk, W, sizeof(LaneRow<U>)>(
      reinterpret_cast<byte_type*>(out + lane),
      [&]<unsigned J>(Row& row) IRS_FORCE_INLINE {
        std::memcpy(&row, in + J * kLanes<U> + lane, sizeof(row));
        row -= base;
      });
  }
}

template<unsigned W, typename U>
IRS_FORCE_INLINE simd::U32x8 JoinStack(const bitpack::Lanes<U>& rows) noexcept {
  if constexpr (W == kMaxBits<U>) {
    return std::bit_cast<simd::U32x8>(rows);
  } else if constexpr (sizeof(U) == 1) {
    return simd::JoinFields<2 * W>(simd::JoinFields<W>(rows));
  } else {
    return simd::JoinFields<W>(rows);
  }
}

template<typename U>
consteval size_t ZippedPlace(size_t lane) noexcept {
  constexpr size_t kPart = 4;
  constexpr size_t kHalf = 16 / sizeof(U);
  const size_t zipped = lane / (2 * kHalf) * (kHalf / kPart);
  const size_t half = lane / kHalf % 2;
  return (zipped + lane % kHalf / kPart) * 2 * kPart + half * kPart +
         lane % kPart;
}

template<typename U, unsigned W>
IRS_FORCE_INLINE void PackStacks(const U* IRS_RESTRICT in,
                                 LaneWord<U>* IRS_RESTRICT out,
                                 U base) noexcept {
  using Rows = bitpack::Lanes<U>;
  using Stack = LaneRow<U>;
  constexpr unsigned kRows = kStackRows<U>;
  bitpack::PackRows<LaneWord<U>, kLanes<U>, kRows * W, sizeof(Stack),
                    kStacks<U>>(
    reinterpret_cast<byte_type*>(out),
    [&]<unsigned J>(Stack& stack) IRS_FORCE_INLINE {
      std::array<Rows, 4> rows;
      for (size_t i = 0; i != rows.size(); ++i) {
        rows[i] = simd::Load<Rows>(in + J * kRows * kLanes<U> +
                                   i * bitpack::kLaneCount<U>) -
                  base;
      }
      if constexpr (kRows == 4) {
        rows = {simd::ZipInHalves<U, false>(rows[0], rows[1]),
                simd::ZipInHalves<U, true>(rows[0], rows[1]),
                simd::ZipInHalves<U, false>(rows[2], rows[3]),
                simd::ZipInHalves<U, true>(rows[2], rows[3])};
      }
      const std::array<simd::U32x8, 4> words = {
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, false>(rows[0], rows[2])),
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, true>(rows[0], rows[2])),
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, false>(rows[1], rows[3])),
        JoinStack<W, U>(simd::ZipInHalves<uint16_t, true>(rows[1], rows[3]))};
      std::memcpy(&stack, &words, sizeof(stack));
    },
    [](byte_type* to, const Stack& stack) IRS_FORCE_INLINE {
      [&]<size_t... L>(std::index_sequence<L...>) IRS_FORCE_INLINE {
        const Stack lanes =
          __builtin_shufflevector(stack, stack, ZippedPlace<U>(L)...);
        simd::Store(to, lanes);
      }(std::make_index_sequence<kLanes<U>>{});
    });
}

template<typename U, unsigned W>
inline constexpr bool kPacked = 0 < W && W < kMaxBits<LaneWord<U>>;

template<typename U, typename Map>
IRS_FORCE_INLINE void MapWholeBlock(const U* IRS_RESTRICT in,
                                    U* IRS_RESTRICT out, Map&& map) noexcept {
  constexpr size_t kCount = sizeof(simd::U8x32) / sizeof(U);
#pragma clang loop unroll_count(16)
  for (size_t i = 0; i != kBlockValues; i += kCount) {
    simd::Store(out + i, map(simd::Load<simd::Vec<U, kCount>>(in + i)));
  }
}

template<typename U, unsigned W>
void PackBlock(const U* IRS_RESTRICT in, LaneWord<U>* IRS_RESTRICT out,
               U base) noexcept {
  if constexpr (W == 0) {
  } else if constexpr (!kPacked<U, W>) {
    MapWholeBlock(in, out,
                  [&](const auto& v) IRS_FORCE_INLINE { return v - base; });
  } else if constexpr (kStackRows<U> > 1) {
    PackStacks<U, W>(in, out, base);
  } else {
    PackLaneRows<U, W, sizeof(simd::U32x8)>(in, out, base);
  }
}

#if defined(__x86_64__)
template<typename U, unsigned W>
IRS_TARGET_AVX512 void PackBlockAvx512(const U* IRS_RESTRICT in,
                                       LaneWord<U>* IRS_RESTRICT out,
                                       U base) noexcept {
  PackLaneRows<U, W, sizeof(simd::U32x16)>(in, out, base);
}

template<typename U>
using WideRows = std::array<bitpack::WideLanes<U>, 2>;

template<unsigned W, typename U>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 simd::U32x16 JoinWideStack(
  const bitpack::WideLanes<U>& rows) noexcept {
  if constexpr (W == kMaxBits<U>) {
    return __builtin_bit_cast(simd::U32x16, rows);
  } else if constexpr (sizeof(U) == 1) {
    return bitpack::JoinWideFields<2 * W>(bitpack::JoinWideFields<W>(rows));
  } else {
    return bitpack::JoinWideFields<W>(rows);
  }
}

template<typename U, unsigned W>
IRS_TARGET_AVX512_VBMI2 void PackBlockWide(const U* IRS_RESTRICT in,
                                           LaneWord<U>* IRS_RESTRICT out,
                                           U base) noexcept {
  using Stack = LaneRow<U>;
  constexpr unsigned kRows = kStackRows<U>;
  constexpr size_t kCount = bitpack::kLaneCount<U, bitpack::kWideBytes>;
  std::array<Stack, kStacks<U>> stacks;
  for (size_t j = 0; j != stacks.size(); ++j) {
    WideRows<U> rows;
    std::memcpy(&rows, in + j * kRows * kLanes<U>, sizeof(rows));
    rows[0] -= base;
    rows[1] -= base;
    const auto join =
      [&]<size_t kHalf>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        return [&]<size_t... E>(std::index_sequence<E...>)
                 IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
                   return JoinWideStack<W, U>(__builtin_shufflevector(
                     rows[0], rows[1],
                     (E % kRows * kLanes<U> + kHalf * (kLanes<U> / 2) +
                      E / kRows)...));
                 }(std::make_index_sequence<kCount>{});
      };
    const std::array<simd::U32x16, 2> words = {join.template operator()<0>(),
                                               join.template operator()<1>()};
    std::memcpy(&stacks[j], &words, sizeof(words));
  }
  bitpack::PackRows<LaneWord<U>, kLanes<U>, kRows * W, sizeof(Stack),
                    kStacks<U>>(reinterpret_cast<byte_type*>(out),
                                [&]<unsigned J>(Stack& stack)
                                  IRS_FORCE_INLINE { stack = stacks[J]; });
}
#endif

template<typename U, bool kAvx512, uint32_t W>
consteval PackBlockKernel<U> PackBlockOf() noexcept {
#if defined(__x86_64__)
  if constexpr (kAvx512 && kPacked<U, W> && kStackRows<U> > 1) {
    return &PackBlockWide<U, W>;
  } else if constexpr (kAvx512 && kPacked<U, W>) {
    return &PackBlockAvx512<U, W>;
  }
#endif
  return &PackBlock<U, W>;
}

template<typename U, bool kAvx512>
inline constexpr auto kPackBlocksOf =
  []<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    return std::array<PackBlockKernel<U>, sizeof...(W)>{
      PackBlockOf<U, kAvx512, W>()...};
  }(std::make_integer_sequence<uint32_t, kMaxBits<U> + 1>{});

template<typename U>
bool PacksWithAvx512() noexcept {
  return kStackRows<U> > 1 ? HasAvx512Vbmi2() : HasAvx512();
}

template<typename U>
const PackBlockKernel<U>* const kPackBlocks =
  PacksWithAvx512<U>() ? kPackBlocksOf<U, true>.data()
                       : kPackBlocksOf<U, false>.data();

template<typename U, unsigned W, size_t kVector>
IRS_FORCE_INLINE void UnpackLaneRows(const LaneWord<U>* IRS_RESTRICT in,
                                     U* IRS_RESTRICT out, U base) noexcept {
  constexpr size_t kChunk = kUnpackLanes<U, W, kVector>;
  using Row = bitpack::Row<LaneWord<U>, kChunk>;
  for (size_t lane = 0; lane != kLanes<U>; lane += kChunk) {
    bitpack::UnpackRows<LaneWord<U>, kChunk, W, sizeof(LaneRow<U>)>(
      reinterpret_cast<const byte_type*>(in + lane),
      [&]<unsigned J>(const Row& row) IRS_FORCE_INLINE {
        simd::Store(out + J * kLanes<U> + lane,
                    __builtin_convertvector(row, simd::Vec<U, kChunk>) + base);
      });
  }
}

template<typename U, unsigned W>
void UnpackBlock(const LaneWord<U>* IRS_RESTRICT in, U* IRS_RESTRICT out,
                 U base) noexcept {
  if constexpr (W == 0) {
    std::fill_n(out, kBlockValues, base);
  } else if constexpr (!kPacked<U, W>) {
    MapWholeBlock(in, out,
                  [&](const auto& v) IRS_FORCE_INLINE { return v + base; });
  } else {
    UnpackLaneRows<U, W, sizeof(simd::U32x8)>(in, out, base);
  }
}

#if defined(__x86_64__)
template<typename U, unsigned W>
IRS_TARGET_AVX512_VBMI2 void UnpackBlockAvx512(
  const LaneWord<U>* IRS_RESTRICT in, U* IRS_RESTRICT out, U base) noexcept {
  UnpackLaneRows<U, W, sizeof(simd::U32x16)>(in, out, base);
}

template<typename U, unsigned W>
IRS_TARGET_AVX512_VBMI2 void UnpackBlockWide(const LaneWord<U>* IRS_RESTRICT in,
                                             U* IRS_RESTRICT out,
                                             U base) noexcept {
  using Stack = LaneRow<U>;
  constexpr unsigned kRows = kStackRows<U>;
  constexpr size_t kCount = bitpack::kLaneCount<U, bitpack::kWideBytes>;
  std::array<Stack, kStacks<U>> stacks;
  bitpack::UnpackRows<LaneWord<U>, kLanes<U>, kRows * W, sizeof(Stack),
                      kStacks<U>, false>(
    reinterpret_cast<const byte_type*>(in),
    [&]<unsigned J>(const Stack& stack)
      IRS_FORCE_INLINE { stacks[J] = stack; });
  for (size_t j = 0; j != stacks.size(); ++j) {
    std::array<simd::U8x64, 2> words;
    std::memcpy(&words, &stacks[j], sizeof(words));
    const auto split =
      [&](const simd::U8x64& word) IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        if constexpr (W == kMaxBits<U>) {
          return __builtin_bit_cast(bitpack::WideLanes<U>, word);
        } else {
          return bitpack::SplitWideGroups<W, U>(word, [](uint32_t k) {
            return k / kRows % 2 * 32 + k % kRows * W;
          });
        }
      };
    const WideRows<U> lanes = {split(words[0]), split(words[1])};
    const auto store =
      [&]<size_t kPart>() IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
        const bitpack::WideLanes<U> rows =
          [&]<size_t... E>(std::index_sequence<E...>)
            IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE {
              return __builtin_shufflevector(
                lanes[0], lanes[1],
                (E % kLanes<U> * kRows + kPart * (kRows / 2) +
                 E / kLanes<U>)...);
            }(std::make_index_sequence<kCount>{});
        const bitpack::WideLanes<U> values = rows + base;
        simd::Store(out + j * kRows * kLanes<U> + kPart * kCount, values);
      };
    store.template operator()<0>();
    store.template operator()<1>();
  }
}
#endif

template<typename U, bool kAvx512, uint32_t W>
consteval UnpackBlockKernel<U> UnpackBlockOf() noexcept {
#if defined(__x86_64__)
  if constexpr (kAvx512 && kPacked<U, W> && kStackRows<U> > 1) {
    return &UnpackBlockWide<U, W>;
  } else if constexpr (kAvx512 && kPacked<U, W>) {
    return &UnpackBlockAvx512<U, W>;
  }
#endif
  return &UnpackBlock<U, W>;
}

template<typename U, bool kAvx512>
inline constexpr auto kUnpackBlocksOf =
  []<uint32_t... W>(std::integer_sequence<uint32_t, W...>) {
    return std::array<UnpackBlockKernel<U>, sizeof...(W)>{
      UnpackBlockOf<U, kAvx512, W>()...};
  }(std::make_integer_sequence<uint32_t, kMaxBits<U> + 1>{});

template<typename U>
const UnpackBlockKernel<U>* const kUnpackBlocks =
  HasAvx512Vbmi2() ? kUnpackBlocksOf<U, true>.data()
                   : kUnpackBlocksOf<U, false>.data();

}  // namespace irs::codecs::numeric
