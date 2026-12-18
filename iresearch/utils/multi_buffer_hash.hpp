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

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/common/read_within_page.hpp"
#include "iresearch/utils/crypto_hash.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace irs::multi_buffer {

inline constexpr size_t kBlockSize = 64;

template<typename Ops>
struct Md5Kernel {
  using Vec = typename Ops::Vec;
  static constexpr size_t kDigestSize = Md5::kDigestSize;
  static constexpr size_t kWords = 4;
  static constexpr size_t kGroups = 2;
  static constexpr bool kBigEndian = false;
  static constexpr std::array<uint32_t, kWords> kInitial = {
    0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476};
  static constexpr std::array<uint32_t, 64> kSine = {
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a,
    0xa8304613, 0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
    0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340,
    0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8,
    0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
    0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
    0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92,
    0xffeff47d, 0x85845dd1, 0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
    0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
  };

  using State = std::array<Vec, kWords * kGroups>;

  static consteval size_t WordOf(size_t step) {
    switch (step / 16) {
      case 0:
        return step;
      case 1:
        return (5 * step + 1) % 16;
      case 2:
        return (3 * step + 5) % 16;
      default:
        return 7 * step % 16;
    }
  }

  static consteval int ShiftOf(size_t step) {
    constexpr int kShifts[4][4] = {
      {7, 12, 17, 22},
      {5, 9, 14, 20},
      {4, 11, 16, 23},
      {6, 10, 15, 21},
    };
    return kShifts[step / 16][step % 4];
  }

  template<size_t kStep>
  IRS_FORCE_INLINE static void Step(State& state, const Vec* words) {
    constexpr size_t kA = (64 - kStep) % 4;
    constexpr size_t kB = (65 - kStep) % 4;
    constexpr size_t kC = (66 - kStep) % 4;
    constexpr size_t kD = (67 - kStep) % 4;
    const Vec sine = Ops::Set1(kSine[kStep]);
    for (size_t group = 0; group < kGroups; ++group) {
      Vec* s = state.data() + group * kWords;
      const Vec mix = [&] {
        if constexpr (kStep < 16) {
          return Ops::F(s[kB], s[kC], s[kD]);
        } else if constexpr (kStep < 32) {
          return Ops::G(s[kB], s[kC], s[kD]);
        } else if constexpr (kStep < 48) {
          return Ops::H(s[kB], s[kC], s[kD]);
        } else {
          return Ops::I(s[kB], s[kC], s[kD]);
        }
      }();
      const Vec sum =
        Ops::Add(Ops::Add(mix, s[kA]),
                 Ops::Add(sine, words[group * 16 + WordOf(kStep)]));
      s[kA] = Ops::Add(s[kB], Ops::template Rotl<ShiftOf(kStep)>(sum));
    }
  }

  IRS_FORCE_INLINE static void Compress(State& state,
                                        const uint8_t* const* blocks) {
    std::array<Vec, 16 * kGroups> words{};
    for (size_t group = 0; group < kGroups; ++group) {
      Ops::GatherLittleEndian(blocks + group * Ops::kLanes,
                              words.data() + group * 16);
    }
    State s = state;
    [&]<size_t... kSteps> [[gnu::always_inline]] (
      std::index_sequence<kSteps...>) {
      (Step<kSteps>(s, words.data()), ...);
    }(std::make_index_sequence<64>{});
    for (size_t i = 0; i < state.size(); ++i) {
      state[i] = Ops::Add(state[i], s[i]);
    }
  }
};

template<typename Ops>
struct Sha1Kernel {
  using Vec = typename Ops::Vec;
  static constexpr size_t kDigestSize = Sha1::kDigestSize;
  static constexpr size_t kWords = 5;
  static constexpr size_t kGroups = 1;
  static constexpr bool kBigEndian = true;
  static constexpr std::array<uint32_t, kWords> kInitial = {
    0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0};

  using State = std::array<Vec, kWords>;

  template<size_t kStep>
  IRS_FORCE_INLINE static void Step(State& s, Vec* w) {
    constexpr size_t kA = (80 - kStep) % 5;
    constexpr size_t kB = (81 - kStep) % 5;
    constexpr size_t kC = (82 - kStep) % 5;
    constexpr size_t kD = (83 - kStep) % 5;
    constexpr size_t kE = (84 - kStep) % 5;
    if constexpr (kStep >= 16) {
      w[kStep % 16] = Ops::template Rotl<1>(Ops::Xor(
        Ops::Xor3(w[kStep % 16], w[(kStep - 3) % 16], w[(kStep - 8) % 16]),
        w[(kStep - 14) % 16]));
    }
    const Vec mix = [&] {
      if constexpr (kStep < 20) {
        return Ops::Choose(s[kB], s[kC], s[kD]);
      } else if constexpr (kStep < 40 || kStep >= 60) {
        return Ops::Parity(s[kB], s[kC], s[kD]);
      } else {
        return Ops::Majority(s[kB], s[kC], s[kD]);
      }
    }();
    constexpr uint32_t kRound[4] = {0x5a827999, 0x6ed9eba1, 0x8f1bbcdc,
                                    0xca62c1d6};
    s[kE] =
      Ops::Add(Ops::Add(Ops::Add(mix, s[kE]), Ops::template Rotl<5>(s[kA])),
               Ops::Add(Ops::Set1(kRound[kStep / 20]), w[kStep % 16]));
    s[kB] = Ops::template Rotl<30>(s[kB]);
  }

  IRS_FORCE_INLINE static void Compress(State& state,
                                        const uint8_t* const* blocks) {
    std::array<Vec, 16> w{};
    Ops::GatherBigEndian(blocks, w.data());
    State s = state;
    [&]<size_t... kSteps> [[gnu::always_inline]] (
      std::index_sequence<kSteps...>) {
      (Step<kSteps>(s, w.data()), ...);
    }(std::make_index_sequence<80>{});
    for (size_t i = 0; i < state.size(); ++i) {
      state[i] = Ops::Add(state[i], s[i]);
    }
  }
};

template<typename Ops, typename Kernel>
struct Lanes {
  using Vec = typename Ops::Vec;
  using Result = Digest<Kernel::kDigestSize>;
  static constexpr size_t kLanes = Ops::kLanes * Kernel::kGroups;

  static void Hash(std::span<const std::string_view> messages,
                   std::span<Result> digests) {
    for (size_t i = 0; i < messages.size(); i += kLanes) {
      const size_t count = std::min(kLanes, messages.size() - i);
      Batch(messages.subspan(i, count), digests.subspan(i, count));
    }
  }

 private:
  static size_t PadTail(std::string_view message, uint8_t* out) {
    static constexpr simd::U8x64 kIndex = __builtin_bit_cast(simd::U8x64, [] {
      std::array<uint8_t, kBlockSize> index{};
      for (size_t i = 0; i < kBlockSize; ++i) {
        index[i] = static_cast<uint8_t>(i);
      }
      return index;
    }());
    const size_t rest = message.size() % kBlockSize;
    simd::U8x64 tail{};
    if (rest != 0) {
      const char* data = message.data() + message.size() - rest;
      if (const char* readable = duckdb::ReadableWithinPage(data, kBlockSize)) {
        std::memcpy(&tail, readable, kBlockSize);
      } else {
        std::memcpy(&tail, data, rest);
      }
    }
    const auto end = static_cast<uint8_t>(rest);
    tail = (tail & __builtin_bit_cast(simd::U8x64, kIndex < end)) |
           (__builtin_bit_cast(simd::U8x64, kIndex == end) & uint8_t{0x80});
    std::memcpy(out, &tail, kBlockSize);
    const size_t blocks = rest < kBlockSize - sizeof(uint64_t) ? 1 : 2;
    if (blocks == 2) {
      std::memset(out + kBlockSize, 0, kBlockSize);
    }
    uint8_t* length = out + blocks * kBlockSize - sizeof(uint64_t);
    const uint64_t bits = uint64_t{message.size()} * 8;
    if constexpr (Kernel::kBigEndian) {
      absl::big_endian::Store64(length, bits);
    } else {
      absl::little_endian::Store64(length, bits);
    }
    return blocks;
  }

  static void Batch(std::span<const std::string_view> rows,
                    std::span<Result> digests) {
    alignas(kBlockSize) std::array<std::array<uint8_t, 2 * kBlockSize>, kLanes>
      tails;
    std::array<size_t, kLanes> full{};
    std::array<size_t, kLanes> last{};
    size_t blocks = 0;
    size_t next = std::numeric_limits<size_t>::max();
    for (size_t lane = 0; lane < kLanes; ++lane) {
      const std::string_view row =
        lane < rows.size() ? rows[lane] : std::string_view{};
      full[lane] = row.size() / kBlockSize;
      last[lane] = full[lane] + PadTail(row, tails[lane].data()) - 1;
      blocks = std::max(blocks, last[lane] + 1);
      if (lane < rows.size()) {
        next = std::min(next, last[lane]);
      }
    }
    typename Kernel::State state{};
    for (size_t group = 0; group < Kernel::kGroups; ++group) {
      for (size_t word = 0; word < Kernel::kWords; ++word) {
        state[group * Kernel::kWords + word] =
          Ops::Set1(Kernel::kInitial[word]);
      }
    }
    for (size_t block = 0; block < blocks; ++block) {
      std::array<const uint8_t*, kLanes> pointers;
      for (size_t lane = 0; lane < kLanes; ++lane) {
        pointers[lane] =
          block < full[lane]
            ? reinterpret_cast<const uint8_t*>(rows[lane].data()) +
                block * kBlockSize
            : tails[lane].data() +
                (std::min(block, last[lane]) - full[lane]) * kBlockSize;
      }
      Kernel::Compress(state, pointers.data());
      if (block != next) {
        continue;
      }
      alignas(kBlockSize) std::array<std::array<uint32_t, Ops::kLanes>,
                                     Kernel::kWords * Kernel::kGroups>
        words;
      for (size_t i = 0; i < state.size(); ++i) {
        Ops::Store(words[i].data(), state[i]);
      }
      next = std::numeric_limits<size_t>::max();
      for (size_t lane = 0; lane < rows.size(); ++lane) {
        if (last[lane] != block) {
          if (last[lane] > block) {
            next = std::min(next, last[lane]);
          }
          continue;
        }
        const size_t group = lane / Ops::kLanes;
        const size_t column = lane % Ops::kLanes;
        for (size_t word = 0; word < Kernel::kWords; ++word) {
          const uint32_t value = words[group * Kernel::kWords + word][column];
          uint8_t* out = digests[lane].data() + word * sizeof(uint32_t);
          if constexpr (Kernel::kBigEndian) {
            absl::big_endian::Store32(out, value);
          } else {
            absl::little_endian::Store32(out, value);
          }
        }
      }
    }
  }
};

void Md5Baseline(std::span<const std::string_view> messages,
                 std::span<Digest<Md5::kDigestSize>> digests);

#if defined(__x86_64__)
void Md5Avx512(std::span<const std::string_view> messages,
               std::span<Digest<Md5::kDigestSize>> digests);
void Sha1Avx512(std::span<const std::string_view> messages,
                std::span<Digest<Sha1::kDigestSize>> digests);
#endif

}  // namespace irs::multi_buffer
