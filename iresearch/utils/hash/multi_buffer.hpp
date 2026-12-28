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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string_view>
#include <utility>

#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/hash/crypto.hpp"

namespace irs::multi_buffer {

inline constexpr size_t kBlockSize = 64;

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

enum class Mix : uint8_t {
  kLow32,
  kHigh32,
  kLow64,
  kHigh64,
  kLowHalves,
  kHighHalves,
  kEvenBlocks,
  kOddBlocks,
};

consteval int MixIndex(Mix mix, size_t lane, size_t lanes) {
  const size_t block = lane & ~size_t{3};
  const size_t source = [&] {
    switch (mix) {
      case Mix::kLow32:
        return block + (lane & 3) / 2 + (lane & 1) * lanes;
      case Mix::kHigh32:
        return block + 2 + (lane & 3) / 2 + (lane & 1) * lanes;
      case Mix::kLow64:
        return block + (lane & 1) + (lane & 2) / 2 * lanes;
      case Mix::kHigh64:
        return block + 2 + (lane & 1) + (lane & 2) / 2 * lanes;
      case Mix::kLowHalves:
        return lane < lanes / 2 ? lane : lanes + lane - lanes / 2;
      case Mix::kHighHalves:
        return lane < lanes / 2 ? lane + lanes / 2 : lanes + lane;
      case Mix::kEvenBlocks:
        return (lane < 8 ? 0 : lanes) + (lane & 4) * 2 + (lane & 3);
      case Mix::kOddBlocks:
        return (lane < 8 ? 0 : lanes) + (lane & 4) * 2 + 4 + (lane & 3);
    }
    std::unreachable();
  }();
  return static_cast<int>(source);
}

template<Mix kMix, typename V, size_t... kLane>
IRS_FORCE_INLINE V Shuffle(V a, V b, std::index_sequence<kLane...>) {
  return __builtin_shufflevector(a, b,
                                 MixIndex(kMix, kLane, sizeof...(kLane))...);
}

template<Mix kMix, typename V>
IRS_FORCE_INLINE V Shuffle(V a, V b) {
  return Shuffle<kMix>(a, b, std::make_index_sequence<simd::kLanes<V>>{});
}

template<typename V, size_t... kByte>
IRS_FORCE_INLINE V ByteSwap32(V words, std::index_sequence<kByte...>) {
  const auto bytes = std::bit_cast<simd::Vec<uint8_t, sizeof(V)>>(words);
  return std::bit_cast<V>(
    __builtin_shufflevector(bytes, bytes, (kByte ^ 3)...));
}

template<int kBits, typename V>
IRS_FORCE_INLINE V Rotl(V x) {
  return (x << kBits) | (x >> (32 - kBits));
}

template<bool kBigEndian, typename V>
IRS_FORCE_INLINE void Gather(const uint8_t* const* blocks, V* words) {
  constexpr size_t kN = simd::kLanes<V>;
  static_assert(kN == 4 || kN == 8 || kN == 16);
  for (size_t chunk = 0; chunk < 16 / kN; ++chunk) {
    std::array<V, kN> rows;
    for (size_t lane = 0; lane < kN; ++lane) {
      std::memcpy(&rows[lane], blocks[lane] + chunk * sizeof(V), sizeof(V));
      if constexpr (kBigEndian) {
        rows[lane] =
          ByteSwap32(rows[lane], std::make_index_sequence<sizeof(V)>{});
      }
    }
    std::array<V, kN> pairs;
    for (size_t i = 0; i < kN; i += 2) {
      pairs[i] = Shuffle<Mix::kLow32>(rows[i], rows[i + 1]);
      pairs[i + 1] = Shuffle<Mix::kHigh32>(rows[i], rows[i + 1]);
    }
    std::array<V, kN> quads;
    for (size_t i = 0; i < kN; i += 4) {
      quads[i] = Shuffle<Mix::kLow64>(pairs[i], pairs[i + 2]);
      quads[i + 1] = Shuffle<Mix::kHigh64>(pairs[i], pairs[i + 2]);
      quads[i + 2] = Shuffle<Mix::kLow64>(pairs[i + 1], pairs[i + 3]);
      quads[i + 3] = Shuffle<Mix::kHigh64>(pairs[i + 1], pairs[i + 3]);
    }
    V* out = words + chunk * kN;
    for (size_t k = 0; k < 4; ++k) {
      if constexpr (kN == 4) {
        out[k] = quads[k];
      } else if constexpr (kN == 8) {
        out[k] = Shuffle<Mix::kLowHalves>(quads[k], quads[k + 4]);
        out[k + 4] = Shuffle<Mix::kHighHalves>(quads[k], quads[k + 4]);
      } else {
        const V low = Shuffle<Mix::kLowHalves>(quads[k], quads[k + 4]);
        const V high = Shuffle<Mix::kHighHalves>(quads[k], quads[k + 4]);
        const V next_low =
          Shuffle<Mix::kLowHalves>(quads[k + 8], quads[k + 12]);
        const V next_high =
          Shuffle<Mix::kHighHalves>(quads[k + 8], quads[k + 12]);
        out[k] = Shuffle<Mix::kEvenBlocks>(low, next_low);
        out[k + 4] = Shuffle<Mix::kOddBlocks>(low, next_low);
        out[k + 8] = Shuffle<Mix::kEvenBlocks>(high, next_high);
        out[k + 12] = Shuffle<Mix::kOddBlocks>(high, next_high);
      }
    }
  }
}

template<size_t N>
struct Md5Kernel {
  using Vec = simd::Vec<uint32_t, N>;
  static constexpr size_t kLanes = N;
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
    for (size_t group = 0; group < kGroups; ++group) {
      Vec* s = state.data() + group * kWords;
      const Vec mix = [&] {
        if constexpr (kStep < 16) {
          return s[kD] ^ (s[kB] & (s[kC] ^ s[kD]));
        } else if constexpr (kStep < 32) {
          return s[kC] ^ (s[kD] & (s[kB] ^ s[kC]));
        } else if constexpr (kStep < 48) {
          return s[kB] ^ s[kC] ^ s[kD];
        } else {
          return s[kC] ^ (s[kB] | ~s[kD]);
        }
      }();
      s[kA] = s[kB] + Rotl<ShiftOf(kStep)>(
                        mix + s[kA] +
                        (words[group * 16 + WordOf(kStep)] + kSine[kStep]));
    }
  }

  IRS_FORCE_INLINE static void Compress(State& state,
                                        const uint8_t* const* blocks) {
    std::array<Vec, 16 * kGroups> words;
    for (size_t group = 0; group < kGroups; ++group) {
      Gather<kBigEndian>(blocks + group * N, words.data() + group * 16);
    }
    State s = state;
    [&]<size_t... kSteps> [[gnu::always_inline]] (
      std::index_sequence<kSteps...>) {
      (Step<kSteps>(s, words.data()), ...);
    }(std::make_index_sequence<64>{});
    for (size_t i = 0; i < state.size(); ++i) {
      state[i] += s[i];
    }
  }
};

template<size_t N>
struct Sha1Kernel {
  using Vec = simd::Vec<uint32_t, N>;
  static constexpr size_t kLanes = N;
  static constexpr size_t kDigestSize = Sha1::kDigestSize;
  static constexpr size_t kWords = 5;
  static constexpr size_t kGroups = 1;
  static constexpr bool kBigEndian = true;
  static constexpr std::array<uint32_t, kWords> kInitial = {
    0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0};
  static constexpr std::array<uint32_t, 4> kRound = {0x5a827999, 0x6ed9eba1,
                                                     0x8f1bbcdc, 0xca62c1d6};

  using State = std::array<Vec, kWords>;

  template<size_t kStep>
  IRS_FORCE_INLINE static void Step(State& s, Vec* w) {
    constexpr size_t kA = (80 - kStep) % 5;
    constexpr size_t kB = (81 - kStep) % 5;
    constexpr size_t kC = (82 - kStep) % 5;
    constexpr size_t kD = (83 - kStep) % 5;
    constexpr size_t kE = (84 - kStep) % 5;
    if constexpr (kStep >= 16) {
      w[kStep % 16] = Rotl<1>(w[kStep % 16] ^ w[(kStep - 3) % 16] ^
                              w[(kStep - 8) % 16] ^ w[(kStep - 14) % 16]);
    }
    const Vec mix = [&] {
      if constexpr (kStep < 20) {
        return s[kD] ^ (s[kB] & (s[kC] ^ s[kD]));
      } else if constexpr (kStep < 40 || kStep >= 60) {
        return s[kB] ^ s[kC] ^ s[kD];
      } else {
        return (s[kB] & s[kC]) | (s[kD] & (s[kB] | s[kC]));
      }
    }();
    s[kE] += mix + Rotl<5>(s[kA]) + (w[kStep % 16] + kRound[kStep / 20]);
    s[kB] = Rotl<30>(s[kB]);
  }

  IRS_FORCE_INLINE static void Compress(State& state,
                                        const uint8_t* const* blocks) {
    std::array<Vec, 16> w;
    Gather<kBigEndian>(blocks, w.data());
    State s = state;
    [&]<size_t... kSteps> [[gnu::always_inline]] (
      std::index_sequence<kSteps...>) {
      (Step<kSteps>(s, w.data()), ...);
    }(std::make_index_sequence<80>{});
    for (size_t i = 0; i < state.size(); ++i) {
      state[i] += s[i];
    }
  }
};

template<size_t N>
struct Sha256Kernel {
  using Vec = simd::Vec<uint32_t, N>;
  static constexpr size_t kLanes = N;
  static constexpr size_t kDigestSize = Sha256::kDigestSize;
  static constexpr size_t kWords = 8;
  static constexpr size_t kGroups = 1;
  static constexpr bool kBigEndian = true;
  static constexpr std::array<uint32_t, kWords> kInitial = {
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
  static constexpr std::array<uint32_t, 64> kRound = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
    0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
    0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
    0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
    0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
    0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
  };

  using State = std::array<Vec, kWords>;

  template<size_t kStep>
  IRS_FORCE_INLINE static void Step(State& s, Vec* w) {
    constexpr size_t kA = (64 - kStep) % 8;
    constexpr size_t kB = (65 - kStep) % 8;
    constexpr size_t kC = (66 - kStep) % 8;
    constexpr size_t kD = (67 - kStep) % 8;
    constexpr size_t kE = (68 - kStep) % 8;
    constexpr size_t kF = (69 - kStep) % 8;
    constexpr size_t kG = (70 - kStep) % 8;
    constexpr size_t kH = (71 - kStep) % 8;
    if constexpr (kStep >= 16) {
      const Vec early = w[(kStep - 15) % 16];
      const Vec late = w[(kStep - 2) % 16];
      w[kStep % 16] += (Rotl<25>(early) ^ Rotl<14>(early) ^ (early >> 3)) +
                       w[(kStep - 7) % 16] +
                       (Rotl<15>(late) ^ Rotl<13>(late) ^ (late >> 10));
    }
    const Vec e = s[kE];
    const Vec a = s[kA];
    const Vec first = s[kH] + (Rotl<26>(e) ^ Rotl<21>(e) ^ Rotl<7>(e)) +
                      (s[kG] ^ (e & (s[kF] ^ s[kG]))) +
                      (w[kStep % 16] + kRound[kStep]);
    const Vec second = (Rotl<30>(a) ^ Rotl<19>(a) ^ Rotl<10>(a)) +
                       ((a & s[kB]) | (s[kC] & (a | s[kB])));
    s[kD] += first;
    s[kH] = first + second;
  }

  IRS_FORCE_INLINE static void Compress(State& state,
                                        const uint8_t* const* blocks) {
    std::array<Vec, 16> w;
    Gather<kBigEndian>(blocks, w.data());
    State s = state;
    [&]<size_t... kSteps> [[gnu::always_inline]] (
      std::index_sequence<kSteps...>) {
      (Step<kSteps>(s, w.data()), ...);
    }(std::make_index_sequence<64>{});
    for (size_t i = 0; i < state.size(); ++i) {
      state[i] += s[i];
    }
  }
};

template<typename Kernel>
struct Lanes {
  using Vec = typename Kernel::Vec;
  using Result = Digest<Kernel::kDigestSize>;
  static constexpr size_t kLanes = Kernel::kLanes * Kernel::kGroups;

  IRS_FORCE_INLINE static void Hash(std::span<const std::string_view> messages,
                                    std::span<Result> digests) {
    for (size_t i = 0; i < messages.size(); i += kLanes) {
      const size_t count = std::min(kLanes, messages.size() - i);
      Batch(messages.subspan(i, count), digests.subspan(i, count));
    }
  }

 private:
  IRS_FORCE_INLINE static size_t PadTail(std::string_view message,
                                         uint8_t* out) {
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

  IRS_FORCE_INLINE static void Batch(std::span<const std::string_view> rows,
                                     std::span<Result> digests) {
    alignas(kBlockSize) std::array<std::array<uint8_t, 2 * kBlockSize>, kLanes>
      tails;
    std::array<const uint8_t*, kLanes> data;
    std::array<size_t, kLanes> full;
    std::array<size_t, kLanes> last;
    size_t blocks = 0;
    for (size_t lane = 0; lane < kLanes; ++lane) {
      const std::string_view row =
        lane < rows.size() ? rows[lane] : std::string_view{};
      data[lane] = reinterpret_cast<const uint8_t*>(row.data());
      full[lane] = row.size() / kBlockSize;
      last[lane] = full[lane] + PadTail(row, tails[lane].data()) - 1;
      blocks = std::max(blocks, last[lane] + 1);
    }
    const uint64_t rows_mask = (uint64_t{2} << (rows.size() - 1)) - 1;
    typename Kernel::State state;
    for (size_t group = 0; group < Kernel::kGroups; ++group) {
      for (size_t word = 0; word < Kernel::kWords; ++word) {
        state[group * Kernel::kWords + word] = Vec{} + Kernel::kInitial[word];
      }
    }
    for (size_t block = 0; block < blocks; ++block) {
      std::array<const uint8_t*, kLanes> pointers;
      for (size_t lane = 0; lane < kLanes; ++lane) {
        pointers[lane] =
          block < full[lane]
            ? data[lane] + block * kBlockSize
            : tails[lane].data() +
                (std::min(block, last[lane]) - full[lane]) * kBlockSize;
      }
      Kernel::Compress(state, pointers.data());
      uint64_t done = 0;
      for (size_t lane = 0; lane < kLanes; ++lane) {
        done |= uint64_t{last[lane] == block} << lane;
      }
      done &= rows_mask;
      if (done == 0) {
        continue;
      }
      alignas(kBlockSize) std::array<std::array<uint32_t, Kernel::kLanes>,
                                     Kernel::kWords * Kernel::kGroups>
        words;
      std::memcpy(words.data(), state.data(), sizeof(words));
      for (; done != 0; done &= done - 1) {
        const size_t lane = std::countr_zero(done);
        const size_t group = lane / Kernel::kLanes;
        const size_t column = lane % Kernel::kLanes;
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

#pragma clang diagnostic pop

void Md5Baseline(std::span<const std::string_view> messages,
                 std::span<Digest<Md5::kDigestSize>> digests);

}  // namespace irs::multi_buffer
