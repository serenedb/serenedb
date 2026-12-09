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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <duckdb/common/bitpacking.hpp>
#include <stdexcept>
#include <vector>

#include "iresearch/formats/column/codecs/preset/preset.hpp"

#ifdef __BMI2__
#include <immintrin.h>
#endif

extern "C" {
#include <fse.h>
#include <huf.h>
}

#undef LIKELY
#undef UNLIKELY
#include "zxc_internal.h"

namespace irs::codecs::preset {
namespace {

constexpr uint32_t kMiniblock = kBitpackMiniblock;
constexpr unsigned kMaxBins = 256;
constexpr unsigned kFseMaxLog = 12;
constexpr double kBinHeaderBits = 48;
constexpr unsigned kNarrowBits = 57;
constexpr double kPatchHeadBits = 3 * 8 * 8;
constexpr unsigned kLocalBits = 10;
constexpr uint64_t kDenseMiniblock = 32;

unsigned BitWidth(uint64_t v) noexcept {
  return static_cast<unsigned>(std::bit_width(v));
}

unsigned PackedWidth(uint64_t span) noexcept {
  const auto width = BitWidth(span);
  return width > kNarrowBits - 1 ? 64 : width;
}

void Check(size_t code, const char* what) {
  if (HUF_isError(code)) {
    throw std::runtime_error{std::string{what} + ": " + HUF_getErrorName(code)};
  }
}

uint64_t LowBits(uint64_t v, unsigned width) noexcept {
#ifdef __BMI2__
  return _bzhi_u64(v, width);
#else
  return width >= 64 ? v : v & ((uint64_t{1} << width) - 1);
#endif
}

template<bool Wide>
uint64_t ReadBits(const uint8_t* data, uint64_t bit, unsigned width) noexcept {
  const auto* at = data + (bit >> 3);
  const auto shift = static_cast<unsigned>(bit & 7);
  uint64_t word;
  std::memcpy(&word, at, sizeof(word));
  word >>= shift;
  if constexpr (Wide) {
    word |= static_cast<uint64_t>(at[8]) << 1 << (63 - shift);
  }
  return LowBits(word, width);
}

uint64_t ReadBits(const uint8_t* data, uint64_t bit, unsigned width) noexcept {
  return width <= kNarrowBits ? ReadBits<false>(data, bit, width)
                              : ReadBits<true>(data, bit, width);
}

template<typename T>
void StoreNarrow(T* dst, __m256i v) noexcept {
  if constexpr (sizeof(T) == 4) {
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst), v);
  } else {
    const auto pick = _mm256_setr_epi8(0, 1, 4, 5, 8, 9, 12, 13, -1, -1, -1, -1,
                                       -1, -1, -1, -1, 0, 1, 4, 5, 8, 9, 12, 13,
                                       -1, -1, -1, -1, -1, -1, -1, -1);
    const auto packed =
      _mm256_permute4x64_epi64(_mm256_shuffle_epi8(v, pick), 0b1000);
    _mm_storeu_si128(reinterpret_cast<__m128i*>(dst),
                     _mm256_castsi256_si128(packed));
  }
}

template<typename T>
void UnpackAdd(const uint8_t* src, const uint8_t* end, T* dst, size_t n,
               unsigned width, uint64_t base, uint64_t scale = 1) noexcept {
  size_t j = 0;
  if (width == 0) {
    std::fill_n(dst, n, static_cast<T>(base));
    return;
  }
  if (width <= 25 && (sizeof(T) < 8 || scale <= UINT32_MAX)) {
    alignas(32) std::array<uint8_t, 32> shuffle;
    alignas(32) std::array<uint32_t, 8> shifts;
    const unsigned upper = (4 * width) >> 3;
    for (unsigned i = 0; i < 8; ++i) {
      const unsigned bit = i * width;
      const unsigned at = (bit >> 3) - (i < 4 ? 0 : upper);
      for (unsigned b = 0; b < 4; ++b) {
        shuffle[i * 4 + b] = static_cast<uint8_t>(at + b);
      }
      shifts[i] = bit & 7;
    }
    const auto order =
      _mm256_load_si256(reinterpret_cast<const __m256i*>(shuffle.data()));
    const auto shift =
      _mm256_load_si256(reinterpret_cast<const __m256i*>(shifts.data()));
    const auto mask = _mm256_set1_epi32(static_cast<int>((1U << width) - 1));
    const auto add = _mm256_set1_epi64x(static_cast<long long>(base));
    const auto add32 = _mm256_set1_epi32(static_cast<int>(base));
    const auto mul = _mm256_cvtepu32_epi64(
      _mm_set1_epi32(static_cast<int>(static_cast<uint32_t>(scale))));
    const auto mul32 = _mm256_set1_epi32(static_cast<int>(scale));
    size_t groups = 0;
    if (n >= 8 && src + upper + 16 <= end) {
      groups = std::min<size_t>(
        n / 8, static_cast<size_t>(end - src - upper - 16) / width + 1);
    }
    const auto run = [&]<bool kScaled>() {
      const auto group = [&](size_t k) {
        const auto* g = src + k * width;
        const auto lo = _mm_loadu_si128(reinterpret_cast<const __m128i*>(g));
        const auto hi =
          _mm_loadu_si128(reinterpret_cast<const __m128i*>(g + upper));
        auto v = _mm256_inserti128_si256(_mm256_castsi128_si256(lo), hi, 1);
        v = _mm256_and_si256(
          _mm256_srlv_epi32(_mm256_shuffle_epi8(v, order), shift), mask);
        if constexpr (sizeof(T) == 8) {
          auto a = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v));
          auto b = _mm256_cvtepu32_epi64(_mm256_extracti128_si256(v, 1));
          if constexpr (kScaled) {
            a = _mm256_mul_epu32(a, mul);
            b = _mm256_mul_epu32(b, mul);
          }
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + k * 8),
                              _mm256_add_epi64(a, add));
          _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + k * 8 + 4),
                              _mm256_add_epi64(b, add));
        } else {
          if constexpr (kScaled) {
            v = _mm256_mullo_epi32(v, mul32);
          }
          StoreNarrow(dst + k * 8, _mm256_add_epi32(v, add32));
        }
      };
      size_t k = 0;
      for (; k + 2 <= groups; k += 2) {
        group(k);
        group(k + 1);
      }
      for (; k < groups; ++k) {
        group(k);
      }
    };
    if (scale == 1) {
      run.template operator()<false>();
    } else {
      run.template operator()<true>();
    }
    j = groups * 8;
  } else if constexpr (sizeof(T) < 8) {
    constexpr size_t kChunk = 256;
    std::array<uint64_t, kChunk> wide;
    for (; j < n; j += kChunk) {
      const auto take = std::min(kChunk, n - j);
      UnpackAdd(src + (j / 8) * width, end, wide.data(), take, width, base,
                scale);
      for (size_t t = 0; t < take; ++t) {
        dst[j + t] = static_cast<T>(wide[t]);
      }
    }
  } else if (width == 64) {
    if (scale == 1) {
      for (; j < n; ++j) {
        uint64_t v;
        std::memcpy(&v, src + j * 8, sizeof(v));
        dst[j] = static_cast<T>(base + v);
      }
    } else {
      for (; j < n; ++j) {
        uint64_t v;
        std::memcpy(&v, src + j * 8, sizeof(v));
        dst[j] = static_cast<T>(base + v * scale);
      }
    }
  } else if (width <= kNarrowBits && scale == 1) {
    alignas(32) std::array<uint8_t, 64> shuffle;
    alignas(32) std::array<uint64_t, 8> shifts;
    std::array<unsigned, 4> loads;
    for (unsigned pair = 0; pair < 4; ++pair) {
      loads[pair] = (2 * pair * width) >> 3;
    }
    for (unsigned i = 0; i < 8; ++i) {
      const unsigned bit = i * width;
      const unsigned at = (bit >> 3) - loads[i / 2];
      for (unsigned b = 0; b < 8; ++b) {
        shuffle[i * 8 + b] = static_cast<uint8_t>(at + b);
      }
      shifts[i] = bit & 7;
    }
    const auto order_a =
      _mm256_load_si256(reinterpret_cast<const __m256i*>(shuffle.data()));
    const auto order_b =
      _mm256_load_si256(reinterpret_cast<const __m256i*>(shuffle.data() + 32));
    const auto shift_a =
      _mm256_load_si256(reinterpret_cast<const __m256i*>(shifts.data()));
    const auto shift_b =
      _mm256_load_si256(reinterpret_cast<const __m256i*>(shifts.data() + 4));
    const auto mask =
      _mm256_set1_epi64x(static_cast<long long>((uint64_t{1} << width) - 1));
    const auto add = _mm256_set1_epi64x(static_cast<long long>(base));
    for (; j + 8 <= n && src + (j / 8) * width + loads[3] + 16 <= end; j += 8) {
      const auto* g = src + (j / 8) * width;
      const auto load = [&](unsigned k) {
        return _mm_loadu_si128(reinterpret_cast<const __m128i*>(g + loads[k]));
      };
      auto a =
        _mm256_inserti128_si256(_mm256_castsi128_si256(load(0)), load(1), 1);
      auto b =
        _mm256_inserti128_si256(_mm256_castsi128_si256(load(2)), load(3), 1);
      a = _mm256_and_si256(
        _mm256_srlv_epi64(_mm256_shuffle_epi8(a, order_a), shift_a), mask);
      b = _mm256_and_si256(
        _mm256_srlv_epi64(_mm256_shuffle_epi8(b, order_b), shift_b), mask);
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + j),
                          _mm256_add_epi64(a, add));
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + j + 4),
                          _mm256_add_epi64(b, add));
    }
  }
  for (; j < n; ++j) {
    dst[j] = static_cast<T>(base + ReadBits(src, j * width, width) * scale);
  }
}

struct Miniblocks {
  uint64_t min;
  uint64_t count;
  const uint8_t* widths;
  unsigned base_width;
  const uint8_t* bases;
  const uint8_t* data;

  explicit Miniblocks(const uint8_t* p, uint64_t n) : count{n} {
    min = GetVarint(p);
    widths = p;
    p += Size();
    base_width = *p++;
    bases = p;
    data = p + (Size() * base_width + 7) / 8;
  }
  uint64_t Size() const noexcept {
    return (count + kMiniblock - 1) / kMiniblock;
  }
  uint64_t Base(uint64_t m) const noexcept {
    return min + ReadBits(bases, m * base_width, base_width);
  }
};

template<typename Get, typename Visit>
void EncodeBitpackOf(size_t count, Get get, Visit visit, std::string& out) {
  PutVarint(out, count);
  if (count == 0) {
    return;
  }
  const auto minis = (count + kMiniblock - 1) / kMiniblock;
  std::vector<uint64_t> lows(minis);
  std::vector<uint8_t> widths(minis);
  std::string packed;
  std::array<uint64_t, kMiniblock> buf;
  auto min = std::numeric_limits<uint64_t>::max();
  for (size_t m = 0; m < minis; ++m) {
    const auto begin = m * kMiniblock;
    const auto n = std::min<size_t>(kMiniblock, count - begin);
    auto lo = std::numeric_limits<uint64_t>::max();
    uint64_t hi = 0;
    for (size_t j = 0; j < n; ++j) {
      const auto x = get(begin + j);
      buf[j] = x;
      lo = std::min(lo, x);
      hi = std::max(hi, x);
      visit(begin + j);
    }
    for (size_t j = 0; j < n; ++j) {
      buf[j] -= lo;
    }
    lows[m] = lo;
    widths[m] = static_cast<uint8_t>(PackedWidth(hi - lo));
    min = std::min(min, lo);
    const auto at = packed.size();
    packed.resize(at +
                  duckdb::BitpackingPrimitives::GetRequiredSize(n, widths[m]));
    duckdb::BitpackingPrimitives::PackBuffer<uint64_t, false>(
      reinterpret_cast<duckdb::data_ptr_t>(packed.data() + at), buf.data(), n,
      widths[m]);
  }
  PutVarint(out, min);
  uint64_t top = 0;
  for (const auto lo : lows) {
    top = std::max(top, lo - min);
  }
  out.append(reinterpret_cast<const char*>(widths.data()), minis);
  const auto base_width = BitWidth(top);
  out.push_back(static_cast<char>(base_width));
  std::string bases;
  BitWriter w{bases};
  for (const auto lo : lows) {
    w.Put(lo - min, base_width);
  }
  w.Finish();
  out.append(bases, 0, (minis * base_width + 7) / 8);
  out += packed;
  out.append(kPadding, '\0');
}

void EncodeBitpack(std::span<const uint64_t> latents, std::string& out) {
  EncodeBitpackOf(
    latents.size(), [&](size_t i) { return latents[i]; }, [](size_t) {}, out);
}

template<typename T>
size_t DecodeBitpack(const uint8_t* in, std::span<T> latents, uint64_t offset,
                     uint64_t scale = 1) {
  const auto* p = in;
  const auto count = GetVarint(p);
  if (count != latents.size()) {
    throw std::runtime_error{"bitpack: count mismatch"};
  }
  if (count == 0) {
    return static_cast<size_t>(p - in);
  }
  const Miniblocks minis{p, count};
  p = minis.data;
  for (uint64_t m = 0; m < minis.Size(); ++m) {
    const auto begin = m * kMiniblock;
    const auto n = std::min<uint64_t>(kMiniblock, count - begin);
    const auto base = offset + minis.Base(m) * scale;
    const auto width = minis.widths[m];
    if (width == 0) {
      std::fill_n(latents.data() + begin, n, static_cast<T>(base));
      continue;
    }
    const auto size = duckdb::BitpackingPrimitives::GetRequiredSize(n, width);
    UnpackAdd(p, p + size + kPadding, latents.data() + begin, n, width, base,
              scale);
    p += size;
  }
  return static_cast<size_t>(p + kPadding - in);
}

unsigned PatchedWidth(const std::array<uint64_t, 65>& hist, size_t count) {
  unsigned top = 64;
  while (top > 0 && hist[top] == 0) {
    --top;
  }
  const auto n = static_cast<double>(count);
  const auto row_bits = static_cast<double>(BitWidth(kMiniblock - 1));
  double best = n * top;
  unsigned width = top;
  uint64_t above = 0;
  for (auto w = top; w-- > 0;) {
    above += hist[w + 1];
    const auto bits = n * w +
                      static_cast<double>(above) * (row_bits + (top - w)) +
                      kPatchHeadBits;
    if (bits < best) {
      best = bits;
      width = w;
    }
  }
  return width;
}

void EncodePatched(std::span<const uint64_t> latents, std::string& out,
                   uint8_t chosen) {
  PutVarint(out, latents.size());
  if (latents.empty()) {
    return;
  }
  const auto n = latents.size();
  unsigned width = chosen;
  uint64_t exceptions = 0;
  uint64_t min = std::numeric_limits<uint64_t>::max();
  if (chosen != kAnyWidth) {
    uint64_t max = 0;
    for (const auto x : latents) {
      min = std::min(min, x);
      max = std::max(max, x);
    }
    exceptions = width < 64 && max - min > (uint64_t{1} << width) - 1 ? 1 : 0;
  } else {
    std::array<std::array<uint64_t, 65>, 4> hists{};
    const auto tally = [&](uint64_t base) {
      auto least = std::numeric_limits<uint64_t>::max();
      size_t i = 0;
      for (; i + 4 <= n; i += 4) {
        least = std::min(
          {least, latents[i], latents[i + 1], latents[i + 2], latents[i + 3]});
        ++hists[0][BitWidth(latents[i] - base)];
        ++hists[1][BitWidth(latents[i + 1] - base)];
        ++hists[2][BitWidth(latents[i + 2] - base)];
        ++hists[3][BitWidth(latents[i + 3] - base)];
      }
      for (; i < n; ++i) {
        least = std::min(least, latents[i]);
        ++hists[0][BitWidth(latents[i] - base)];
      }
      return least;
    };
    min = tally(0);
    if (min != 0) {
      hists = {};
      tally(min);
    }
    std::array<uint64_t, 65> hist{};
    for (size_t w = 0; w < hist.size(); ++w) {
      hist[w] = hists[0][w] + hists[1][w] + hists[2][w] + hists[3][w];
    }
    width = PatchedWidth(hist, n);
    for (auto w = width + 1; w < hist.size(); ++w) {
      exceptions += hist[w];
    }
  }
  PutVarint(out, min);
  out.push_back(static_cast<char>(width));
  const auto mask = width >= 64 ? ~uint64_t{0} : (uint64_t{1} << width) - 1;
  const auto low = [&](size_t k) { return (latents[k] - min) & mask; };
  if (exceptions == 0) {
    PutVarint(out, 0);
    EncodeBitpackOf(n, low, [](size_t) {}, out);
    return;
  }
  std::vector<uint64_t> rows;
  std::vector<uint64_t> highs;
  std::array<uint64_t, kMiniblock> mini_rows;
  std::array<uint64_t, kMiniblock> mini_highs;
  size_t found = 0;
  std::string body;
  EncodeBitpackOf(
    n, low,
    [&](size_t k) {
      const auto high = (latents[k] - min) >> width;
      mini_rows[found] = k;
      mini_highs[found] = high;
      found += high != 0 ? 1 : 0;
      if (((k + 1) % kMiniblock == 0 || k + 1 == n) && found != 0) {
        rows.insert(rows.end(), mini_rows.begin(),
                    mini_rows.begin() + static_cast<ptrdiff_t>(found));
        highs.insert(highs.end(), mini_highs.begin(),
                     mini_highs.begin() + static_cast<ptrdiff_t>(found));
        found = 0;
      }
    },
    body);
  PutVarint(out, rows.size());
  out += body;
  const auto minis = (latents.size() + kMiniblock - 1) / kMiniblock;
  std::vector<uint64_t> counts(minis, 0);
  for (const auto row : rows) {
    ++counts[row / kMiniblock];
  }
  const auto count_width = BitWidth(*absl::c_max_element(counts));
  const auto high_width = BitWidth(*absl::c_max_element(highs));
  out.push_back(static_cast<char>(count_width));
  out.push_back(static_cast<char>(high_width));
  std::string bits;
  {
    BitWriter w{bits};
    for (const auto c : counts) {
      w.Put(c, count_width);
    }
    for (const auto row : rows) {
      w.Put(row % kMiniblock, kLocalBits);
    }
    for (const auto high : highs) {
      w.Put(high, high_width);
    }
    w.Finish();
  }
  PutVarint(out, bits.size());
  out += bits;
  out.append(kPadding, '\0');
}

struct PatchLayout {
  const uint8_t* bits = nullptr;
  unsigned count_width = 0;
  unsigned high_width = 0;
  uint64_t locals = 0;
  uint64_t highs = 0;
};

const uint8_t* ReadPatchLayout(const uint8_t* p, uint64_t count,
                               uint64_t exceptions, PatchLayout& layout) {
  layout.count_width = *p++;
  layout.high_width = *p++;
  const auto size = GetVarint(p);
  layout.bits = p;
  const auto minis = (count + kMiniblock - 1) / kMiniblock;
  layout.locals = minis * layout.count_width;
  layout.highs = layout.locals + exceptions * kLocalBits;
  return p + size + kPadding;
}

template<typename T>
size_t DecodePatched(const uint8_t* in, std::span<T> latents, uint64_t offset,
                     uint64_t scale = 1) {
  const auto* p = in;
  const auto count = GetVarint(p);
  if (count != latents.size()) {
    throw std::runtime_error{"patched: count mismatch"};
  }
  if (count == 0) {
    return static_cast<size_t>(p - in);
  }
  const auto min = GetVarint(p);
  const unsigned width = *p++;
  const auto exceptions = GetVarint(p);
  p += DecodeBitpack(p, latents, offset + min * scale, scale);
  if (exceptions != 0) {
    PatchLayout layout;
    p = ReadPatchLayout(p, count, exceptions, layout);
    const auto minis = (count + kMiniblock - 1) / kMiniblock;
    uint64_t k = 0;
    for (uint64_t m = 0; m < minis; ++m) {
      const auto n =
        ReadBits(layout.bits, m * layout.count_width, layout.count_width);
      for (const auto end = k + n; k < end; ++k) {
        const auto row =
          m * kMiniblock +
          ReadBits(layout.bits, layout.locals + k * kLocalBits, kLocalBits);
        latents[row] = static_cast<T>(
          latents[row] +
          (ReadBits(layout.bits, layout.highs + k * layout.high_width,
                    layout.high_width)
           << width) *
            scale);
      }
    }
  }
  return static_cast<size_t>(p - in);
}

uint64_t GetBitpack(const uint8_t* in, uint64_t index) {
  const auto* p = in;
  const auto count = GetVarint(p);
  if (index >= count) {
    throw std::runtime_error{"bitpack: index out of range"};
  }
  const Miniblocks minis{p, count};
  const auto m = index / kMiniblock;
  uint64_t units = 0;
  for (uint64_t j = 0; j < m; ++j) {
    units += minis.widths[j];
  }
  return minis.Base(m) + duckdb::BitpackingPrimitives::UnPackValue<uint64_t>(
                           minis.data + units * (kMiniblock / 8),
                           index % kMiniblock, minis.widths[m]);
}

struct Bin {
  uint64_t lower;
  uint64_t upper;
  uint64_t count;
  unsigned width;
};

double BinCost(double count, unsigned width, double total) {
  if (count == 0) {
    return 0;
  }
  return count * (-std::log2(count / total) + width) + kBinHeaderBits;
}

void MergeBins(std::vector<Bin>& bins, double scale) {
  const auto n = bins.size();
  if (n < 2) {
    return;
  }
  double total = 0;
  for (const auto& bin : bins) {
    total += static_cast<double>(bin.count);
  }
  total *= scale;
  const auto delta = [&](size_t i) {
    const auto& a = bins[i];
    const auto& b = bins[i + 1];
    return BinCost(scale * static_cast<double>(a.count + b.count),
                   BitWidth(b.upper - a.lower), total) -
           BinCost(scale * static_cast<double>(a.count), a.width, total) -
           BinCost(scale * static_cast<double>(b.count), b.width, total);
  };
  std::vector<double> deltas(n - 1);
  for (size_t i = 0; i < deltas.size(); ++i) {
    deltas[i] = delta(i);
  }
  while (!deltas.empty()) {
    const auto at =
      static_cast<size_t>(absl::c_min_element(deltas) - deltas.begin());
    if (deltas[at] >= 0 && bins.size() <= kMaxBins) {
      break;
    }
    auto& a = bins[at];
    const auto& b = bins[at + 1];
    a.upper = b.upper;
    a.count += b.count;
    a.width = BitWidth(a.upper - a.lower);
    bins.erase(bins.begin() + static_cast<ptrdiff_t>(at) + 1);
    deltas.erase(deltas.begin() + static_cast<ptrdiff_t>(at));
    if (at > 0) {
      deltas[at - 1] = delta(at - 1);
    }
    if (at < deltas.size()) {
      deltas[at] = delta(at);
    }
  }
}

struct Run {
  uint64_t value;
  uint64_t count;
};

std::vector<Bin> BuildBins(std::span<const Run> runs, uint64_t n) {
  std::vector<Bin> bins;
  const auto step = (n + kMaxBins - 1) / kMaxBins;
  for (size_t r = 0; r < runs.size();) {
    auto end = r;
    uint64_t size = 0;
    while (end < runs.size()) {
      const bool heavy = runs[end].count >= step;
      if (heavy && end > r) {
        break;
      }
      size += runs[end++].count;
      if (heavy || size >= step) {
        break;
      }
    }
    bins.push_back({runs[r].value, runs[end - 1].value, size,
                    BitWidth(runs[end - 1].value - runs[r].value)});
    r = end;
  }
  MergeBins(bins, 1);
  return bins;
}

unsigned VarintSize(uint64_t v) noexcept {
  return v < 0x80 ? 1 : (BitWidth(v) + 6) / 7;
}

void PutBins(ByteCoder coder, std::span<const Bin> bins,
             std::span<const uint64_t> latents, std::span<uint8_t> ids,
             uint32_t page, std::string& out) {
  if (page != 0) {
    out.push_back(static_cast<char>(std::countr_zero(page)));
  }
  PutVarint(out, bins.size());
  uint64_t prev = 0;
  bool uniform = true;
  for (const auto& bin : bins) {
    PutVarint(out, bin.lower - prev);
    out.push_back(static_cast<char>(bin.width));
    prev = bin.lower;
    uniform &= bin.width == bins[0].width;
  }
  if (bins.size() > 1) {
    if (page != 0) {
      EncodePagedBytes(coder, ids, page, out);
    } else {
      EncodeBytes(coder, ids, out);
    }
  }
  if (page != 0 && !uniform) {
    std::vector<uint64_t> bits(PageCount(latents.size(), page));
    const auto shift = std::countr_zero(page);
    for (size_t i = 0; i < latents.size(); ++i) {
      bits[i >> shift] += bins[ids[i]].width;
    }
    PutSteps(bits, out);
  }
  alignas(64) std::array<uint64_t, kMaxBins> lowers;
  alignas(64) std::array<uint8_t, kMaxBins> widths;
  for (size_t b = 0; b < bins.size(); ++b) {
    lowers[b] = bins[b].lower;
    widths[b] = static_cast<uint8_t>(bins[b].width);
  }
  uint64_t total = 0;
  for (const auto id : ids) {
    total += widths[id];
  }
  const auto start = out.size();
  const auto bytes = (total + 63) / 64 * 8;
  out.resize(start + bytes + kPadding + sizeof(uint64_t));
  auto* word = reinterpret_cast<uint8_t*>(out.data() + start);
  uint64_t acc = 0;
  unsigned fill = 0;
  const auto append = [&](uint64_t value, unsigned width) {
    acc |= value << fill;
    std::memcpy(word, &acc, sizeof(acc));
    const auto spill = fill == 0 ? 0 : (value >> 1) >> (63 - fill);
    const bool full = fill + width >= 64;
    acc = full ? spill : acc;
    word += full ? sizeof(acc) : 0;
    fill = (fill + width) & 63;
  };
  size_t i = 0;
  for (; i + 4 <= latents.size(); i += 4) {
    const unsigned w0 = widths[ids[i]];
    const unsigned w1 = widths[ids[i + 1]];
    const unsigned w2 = widths[ids[i + 2]];
    const unsigned w3 = widths[ids[i + 3]];
    const auto v0 = latents[i] - lowers[ids[i]];
    const auto v1 = latents[i + 1] - lowers[ids[i + 1]];
    const auto v2 = latents[i + 2] - lowers[ids[i + 2]];
    const auto v3 = latents[i + 3] - lowers[ids[i + 3]];
    const auto s2 = w0 + w1;
    const auto s3 = s2 + w2;
    const auto all = s3 + w3;
    if (all < 64) {
      append(v0 | (v1 << w0) | (v2 << s2) | (v3 << s3), all);
      continue;
    }
    append(v0, w0);
    append(v1, w1);
    append(v2, w2);
    append(v3, w3);
  }
  for (; i < latents.size(); ++i) {
    const auto id = ids[i];
    append(latents[i] - lowers[id], widths[id]);
  }
  std::memcpy(word, &acc, sizeof(acc));
  out.resize(start + bytes + kPadding);
}

constexpr size_t kBinsSample = 4096;
constexpr uint64_t kDenseBins = 4096;

void EncodeBins(ByteCoder coder, std::span<const uint64_t> latents,
                uint32_t page, std::string& out) {
  PutVarint(out, latents.size());
  if (latents.empty()) {
    return;
  }
  const auto n = latents.size();
  const auto [lo, hi] = std::ranges::minmax(latents);
  const auto span = hi - lo;
  std::vector<Run> runs;
  std::vector<uint8_t> ids(n);
  if (span < std::max<uint64_t>(n, kDenseBins)) {
    std::vector<uint32_t> slots(span + 1, 0);
    for (const auto x : latents) {
      ++slots[x - lo];
    }
    for (uint64_t v = 0; v <= span; ++v) {
      if (slots[v] != 0) {
        runs.push_back({lo + v, slots[v]});
      }
    }
    const auto bins = BuildBins(runs, n);
    size_t b = 0;
    for (uint64_t v = 0; v <= span; ++v) {
      while (b + 1 < bins.size() && bins[b + 1].lower <= lo + v) {
        ++b;
      }
      slots[v] = static_cast<uint32_t>(b);
    }
    for (size_t i = 0; i < n; ++i) {
      ids[i] = static_cast<uint8_t>(slots[latents[i] - lo]);
    }
    PutBins(coder, bins, latents, ids, page, out);
    return;
  }
  std::vector<uint64_t> sorted{latents.begin(), latents.end()};
  absl::c_sort(sorted);
  for (size_t i = 0; i < n;) {
    auto run = i + 1;
    while (run < n && sorted[run] == sorted[i]) {
      ++run;
    }
    runs.push_back({sorted[i], run - i});
    i = run;
  }
  const auto bins = BuildBins(runs, n);
  std::vector<uint64_t> lowers;
  lowers.reserve(bins.size());
  for (const auto& bin : bins) {
    lowers.push_back(bin.lower);
  }
  for (size_t i = 0; i < n; ++i) {
    const auto it = absl::c_upper_bound(lowers, latents[i]);
    ids[i] = static_cast<uint8_t>(it - lowers.begin() - 1);
  }
  PutBins(coder, bins, latents, ids, page, out);
}

template<size_t Lanes>
void FindCuts(const uint64_t* cuts, const uint64_t* x, uint8_t* ids) noexcept {
  std::array<unsigned, Lanes> k{};
  for (unsigned step = kMaxBins / 2; step != 0; step >>= 1) {
    for (size_t j = 0; j < Lanes; ++j) {
      k[j] += cuts[k[j] + step] <= x[j] ? step : 0;
    }
  }
  for (size_t j = 0; j < Lanes; ++j) {
    ids[j] = static_cast<uint8_t>(k[j]);
  }
}

void SortSample(std::span<uint64_t> sample) {
  constexpr unsigned kDigit = 11;
  constexpr unsigned kMaxPasses = 6;
  const auto [lo, hi] = std::ranges::minmax(sample);
  const auto passes = (BitWidth(hi - lo) + kDigit - 1) / kDigit;
  if (passes > kMaxPasses || sample.size() < 64) {
    absl::c_sort(sample);
    return;
  }
  std::vector<uint64_t> other(sample.size());
  auto* from = sample.data();
  auto* to = other.data();
  for (unsigned pass = 0; pass < passes; ++pass) {
    std::array<uint32_t, (size_t{1} << kDigit) + 1> counts{};
    const auto shift = pass * kDigit;
    const auto digit = [&](uint64_t v) {
      return static_cast<size_t>(((v - lo) >> shift) &
                                 ((uint64_t{1} << kDigit) - 1));
    };
    for (size_t i = 0; i < sample.size(); ++i) {
      ++counts[digit(from[i]) + 1];
    }
    for (size_t d = 1; d < counts.size(); ++d) {
      counts[d] += counts[d - 1];
    }
    for (size_t i = 0; i < sample.size(); ++i) {
      to[counts[digit(from[i])]++] = from[i];
    }
    std::swap(from, to);
  }
  if (from != sample.data()) {
    std::copy_n(from, sample.size(), sample.data());
  }
}

bool BucketCuts(const std::array<uint64_t, kMaxBins>& cuts, size_t ncuts,
                std::span<const uint64_t> latents, std::span<uint8_t> ids) {
  constexpr unsigned kBucketBits = 12;
  constexpr unsigned kMaxScan = 4;
  const auto [lo, hi] = std::ranges::minmax(latents);
  const auto span = hi - lo;
  const auto bits = BitWidth(span);
  const unsigned shift = bits > kBucketBits ? bits - kBucketBits : 0;
  const auto buckets = static_cast<size_t>(span >> shift) + 1;
  std::array<uint64_t, kMaxBins + kMaxScan + 1> bounds;
  std::copy_n(cuts.begin(), ncuts, bounds.begin());
  std::fill(bounds.begin() + static_cast<ptrdiff_t>(ncuts), bounds.end(),
            std::numeric_limits<uint64_t>::max());
  std::array<uint8_t, (size_t{1} << kBucketBits) + 1> first;
  size_t k = 0;
  constexpr auto kTop = std::numeric_limits<uint64_t>::max();
  for (size_t b = 0; b <= buckets; ++b) {
    const auto offset = b == buckets && shift + kBucketBits >= 64
                          ? kTop
                          : static_cast<uint64_t>(b) << shift;
    const auto start = offset > kTop - lo ? kTop : lo + offset;
    while (k + 1 < ncuts && bounds[k + 1] <= start) {
      ++k;
    }
    first[b] = static_cast<uint8_t>(k);
    if (b != 0 && first[b] - first[b - 1] > kMaxScan) {
      return false;
    }
  }
  for (size_t i = 0; i < latents.size(); ++i) {
    const auto x = latents[i];
    size_t at = first[(x - lo) >> shift];
    at += static_cast<size_t>(bounds[at + 1] <= x) +
          static_cast<size_t>(bounds[at + 2] <= x) +
          static_cast<size_t>(bounds[at + 3] <= x) +
          static_cast<size_t>(bounds[at + 4] <= x);
    ids[i] = static_cast<uint8_t>(std::min(at, ncuts - 1));
  }
  return true;
}

void EncodeBinsSampled(ByteCoder coder, std::span<const uint64_t> latents,
                       uint32_t page, std::string& out) {
  const auto n = latents.size();
  if (n <= kBinsSample) {
    EncodeBins(coder, latents, page, out);
    return;
  }
  PutVarint(out, n);
  std::vector<uint64_t> sample(kBinsSample);
  const auto stride = n / kBinsSample;
  for (size_t i = 0; i < kBinsSample; ++i) {
    sample[i] = latents[SampleAt(i, stride)];
  }
  SortSample(sample);
  alignas(64) std::array<uint64_t, kMaxBins> cuts;
  cuts.fill(std::numeric_limits<uint64_t>::max());
  size_t ncuts = 0;
  const auto add = [&](uint64_t cut) {
    if (ncuts < kMaxBins && (ncuts == 0 || cut > cuts[ncuts - 1])) {
      cuts[ncuts++] = cut;
    }
  };
  constexpr size_t kMaxHeavy = 100;
  std::vector<size_t> runs;
  for (size_t i = 0; i < kBinsSample;) {
    auto run = i + 1;
    while (run < kBinsSample && sample[run] == sample[i]) {
      ++run;
    }
    runs.push_back(run - i);
    i = run;
  }
  auto heavy_at = kBinsSample / kMaxBins;
  if (runs.size() > kMaxHeavy) {
    absl::c_nth_element(runs, runs.begin() + kMaxHeavy, std::greater{});
    heavy_at = std::max(heavy_at, runs[kMaxHeavy] + 1);
  }
  size_t heavy_runs = 0;
  size_t heavy_values = 0;
  for (const auto length : runs) {
    if (length >= heavy_at) {
      ++heavy_runs;
      heavy_values += length;
    }
  }
  const auto budget = kMaxBins - 2 * heavy_runs - 1;
  const auto step = std::max(
    kBinsSample / kMaxBins, (kBinsSample - heavy_values + budget - 1) / budget);
  for (size_t i = 0; i < kBinsSample && ncuts < kMaxBins;) {
    auto end = i;
    while (end < kBinsSample) {
      auto run = end + 1;
      while (run < kBinsSample && sample[run] == sample[end]) {
        ++run;
      }
      const bool heavy = run - end >= heavy_at;
      if (heavy && end > i) {
        break;
      }
      end = run;
      if (heavy || end - i >= step) {
        break;
      }
    }
    add(ncuts == 0 ? 0 : sample[i]);
    if (end - i >= heavy_at && sample[end - 1] == sample[i]) {
      add(sample[i]);
      if (sample[i] != std::numeric_limits<uint64_t>::max()) {
        add(sample[i] + 1);
      }
    }
    i = end;
  }
  std::vector<uint8_t> ids(n);
  size_t i = 0;
  if (!BucketCuts(cuts, ncuts, latents, ids)) {
    for (; i + 4 <= n; i += 4) {
      FindCuts<4>(cuts.data(), latents.data() + i, ids.data() + i);
    }
    for (; i < n; ++i) {
      FindCuts<1>(cuts.data(), latents.data() + i, ids.data() + i);
    }
  }
  constexpr size_t kWays = 4;
  std::array<std::array<uint64_t, kMaxBins>, kWays> lo;
  std::array<std::array<uint64_t, kMaxBins>, kWays> hi{};
  std::array<std::array<uint64_t, kMaxBins>, kWays> count{};
  for (auto& l : lo) {
    l.fill(std::numeric_limits<uint64_t>::max());
  }
  const auto tally = [&](size_t way, size_t at) {
    const auto k = ids[at];
    const auto x = latents[at];
    lo[way][k] = std::min(lo[way][k], x);
    hi[way][k] = std::max(hi[way][k], x);
    ++count[way][k];
  };
  for (i = 0; i + kWays <= n; i += kWays) {
    tally(0, i);
    tally(1, i + 1);
    tally(2, i + 2);
    tally(3, i + 3);
  }
  for (; i < n; ++i) {
    tally(0, i);
  }
  std::vector<Bin> bins;
  std::array<uint64_t, kMaxBins> first{};
  std::array<bool, kMaxBins> used{};
  for (size_t k = 0; k < kMaxBins; ++k) {
    uint64_t c = 0;
    auto l = std::numeric_limits<uint64_t>::max();
    uint64_t h = 0;
    for (size_t way = 0; way < kWays; ++way) {
      c += count[way][k];
      l = std::min(l, lo[way][k]);
      h = std::max(h, hi[way][k]);
    }
    first[k] = l;
    used[k] = c != 0;
    if (c != 0) {
      bins.push_back({l, h, c, BitWidth(h - l)});
    }
  }
  MergeBins(bins, 1);
  std::array<uint8_t, kMaxBins> map{};
  size_t j = 0;
  for (size_t k = 0; k < kMaxBins; ++k) {
    if (!used[k]) {
      continue;
    }
    while (j + 1 < bins.size() && bins[j].upper < first[k]) {
      ++j;
    }
    map[k] = static_cast<uint8_t>(j);
  }
  for (auto& id : ids) {
    id = map[id];
  }
  PutBins(coder, bins, latents, ids, page, out);
}

template<bool Wide>
uint64_t UnpackFixed(const uint8_t* bits, uint64_t pos, uint64_t lower,
                     unsigned width, std::span<uint64_t> latents) {
  for (auto& v : latents) {
    v = lower + ReadBits<Wide>(bits, pos, width);
    pos += width;
  }
  return pos;
}

uint64_t UnpackFixed(const uint8_t* bits, uint64_t pos, uint64_t lower,
                     unsigned width, std::span<uint64_t> latents) {
  if (width == 0) {
    absl::c_fill(latents, lower);
    return pos;
  }
  return width <= kNarrowBits
           ? UnpackFixed<false>(bits, pos, lower, width, latents)
           : UnpackFixed<true>(bits, pos, lower, width, latents);
}

template<bool Wide>
uint64_t UnpackBins(const uint8_t* bits, uint64_t pos, const uint8_t* ids,
                    const uint64_t* lowers, const uint8_t* widths,
                    std::span<uint64_t> latents) {
  auto* out = latents.data();
#pragma clang loop unroll_count(4)
  for (size_t i = 0; i < latents.size(); ++i) {
    const auto bin = ids[i];
    const unsigned width = widths[bin];
    out[i] = lowers[bin] + ReadBits<Wide>(bits, pos, width);
    pos += width;
  }
  return pos;
}

void LookupBins(const uint8_t* ids, const uint64_t* lowers,
                std::span<uint64_t> latents) {
  auto* out = latents.data();
  for (size_t i = 0; i < latents.size(); ++i) {
    out[i] = lowers[ids[i]];
  }
}

uint64_t UnpackBins(const uint8_t* bits, uint64_t pos, const uint8_t* ids,
                    const uint64_t* lowers, const uint8_t* widths, unsigned top,
                    std::span<uint64_t> latents) {
  if (top == 0) {
    LookupBins(ids, lowers, latents);
    return pos;
  }
  return top <= kNarrowBits
           ? UnpackBins<false>(bits, pos, ids, lowers, widths, latents)
           : UnpackBins<true>(bits, pos, ids, lowers, widths, latents);
}

constexpr uint8_t kPagedTag = 0x80;
constexpr uint64_t kMinPage = 16;
constexpr uint64_t kQuadHuf = 1024;
constexpr uint64_t kGroup = 32;

uint64_t PageSizeOf(uint8_t log) {
  if (log < 5 || log > 31) {
    throw std::runtime_error{"pages: bad page size"};
  }
  return uint64_t{1} << log;
}

void CheckPage(uint32_t page) {
  if (page != 0 && (!std::has_single_bit(page) || page < kGroup)) {
    throw std::runtime_error{"pages: page size must be a power of two >= 32"};
  }
}

struct BinTable {
  size_t size = 0;
  unsigned top = 0;
  bool uniform = true;

  const uint8_t* Read(const uint8_t* p, uint64_t offset, uint64_t* lowers,
                      uint8_t* widths) {
    size = GetVarint(p);
    if (size == 0 || size > kMaxBins) {
      throw std::runtime_error{"bins: bad bin count"};
    }
    auto lower = offset;
    top = 0;
    uniform = true;
    for (size_t b = 0; b < size; ++b) {
      lower += GetVarint(p);
      lowers[b] = lower;
      widths[b] = *p++;
      top = std::max<unsigned>(top, widths[b]);
      uniform &= widths[b] == widths[0];
    }
    return p;
  }
};

size_t DecodeBins(const uint8_t* in, std::span<uint64_t> latents,
                  uint64_t offset, bool paged) {
  const auto* p = in;
  const auto count = GetVarint(p);
  if (count != latents.size()) {
    throw std::runtime_error{"bins: count mismatch"};
  }
  if (count == 0) {
    return static_cast<size_t>(p - in);
  }
  const auto page = paged ? PageSizeOf(*p++) : count;
  alignas(64) std::array<uint64_t, kMaxBins> lowers;
  alignas(64) std::array<uint8_t, kMaxBins> widths;
  BinTable table;
  p = table.Read(p, offset, lowers.data(), widths.data());
  uint64_t bits = 0;
  if (table.size == 1) {
    bits = UnpackFixed(p, 0, lowers[0], table.top, latents);
  } else {
    auto* ids = reinterpret_cast<uint8_t*>(latents.data()) + 7 * count;
    if (paged) {
      PagedBytes bytes;
      p = bytes.Open(p, page, true);
      bytes.All(ids);
      if (!table.uniform) {
        p = SkipSteps(p, PageCount(count, page));
      }
    } else {
      p += DecodeBytes(p, {ids, count});
    }
    bits =
      UnpackBins(p, 0, ids, lowers.data(), widths.data(), table.top, latents);
  }
  p += (bits + 63) / 64 * 8 + kPadding;
  return static_cast<size_t>(p - in);
}

template<bool Fast>
size_t FseDecode(uint8_t* dst, size_t n, const uint8_t* src, size_t size,
                 const FSE_DTable* table) {
  BIT_DStream_t bits;
  Check(BIT_initDStream(&bits, src, size), "fse page");
  FSE_DState_t first;
  FSE_DState_t second;
  FSE_initDState(&first, &bits, table);
  FSE_initDState(&second, &bits, table);
  const auto get = [&](FSE_DState_t& state) {
    if constexpr (Fast) {
      return FSE_decodeSymbolFast(&state, &bits);
    } else {
      return FSE_decodeSymbol(&state, &bits);
    }
  };
  auto* op = dst;
  auto* const end = dst + n;
  if (BIT_reloadDStream(&bits) == BIT_DStream_overflow) {
    throw std::runtime_error{"fse: corrupt page"};
  }
  for (; (BIT_reloadDStream(&bits) == BIT_DStream_unfinished) & (op + 3 < end);
       op += 4) {
    op[0] = get(first);
    op[1] = get(second);
    op[2] = get(first);
    op[3] = get(second);
  }
  while (true) {
    if (op + 2 > end) {
      throw std::runtime_error{"fse: page overflow"};
    }
    *op++ = get(first);
    if (BIT_reloadDStream(&bits) == BIT_DStream_overflow) {
      *op++ = get(second);
      break;
    }
    if (op + 2 > end) {
      throw std::runtime_error{"fse: page overflow"};
    }
    *op++ = get(second);
    if (BIT_reloadDStream(&bits) == BIT_DStream_overflow) {
      *op++ = get(first);
      break;
    }
  }
  return static_cast<size_t>(op - dst);
}

struct HufCell {
  uint8_t bits;
  uint8_t symbol;
};

template<size_t N>
void HufStreams(const uint32_t* table, std::array<const uint8_t*, N> src,
                std::array<size_t, N> size, std::array<uint8_t*, N> out,
                size_t n, bool whole) {
  const unsigned log = reinterpret_cast<const uint8_t*>(table)[2];
  const auto* cells = reinterpret_cast<const HufCell*>(table + 1);
  std::array<BIT_DStream_t, N> bits;
  for (size_t s = 0; s < N; ++s) {
    Check(BIT_initDStream(&bits[s], src[s], size[s]), "huf page");
  }
  const auto one = [&](size_t s) {
    const auto v = BIT_lookBitsFast(&bits[s], log);
    BIT_skipBits(&bits[s], cells[v].bits);
    return cells[v].symbol;
  };
  size_t j = 0;
  for (; j + 4 <= n; j += 4) {
    for (size_t s = 0; s < N; ++s) {
      BIT_reloadDStream(&bits[s]);
    }
    for (size_t k = 0; k < 4; ++k) {
      for (size_t s = 0; s < N; ++s) {
        out[s][j + k] = one(s);
      }
    }
  }
  for (size_t s = 0; s < N; ++s) {
    BIT_reloadDStream(&bits[s]);
  }
  for (; j < n; ++j) {
    for (size_t s = 0; s < N; ++s) {
      out[s][j] = one(s);
    }
  }
  for (size_t s = 0; s < N && whole; ++s) {
    BIT_reloadDStream(&bits[s]);
    if (!BIT_endOfDStream(&bits[s])) {
      throw std::runtime_error{"huf: corrupt page"};
    }
  }
}

const uint8_t* SkipBytes(const uint8_t* in) {
  const auto* p = in;
  const auto coder = static_cast<ByteCoder>(*p++);
  const auto n = GetVarint(p);
  switch (coder) {
    case ByteCoder::Raw:
      return p + n;
    case ByteCoder::Rle:
      return p + 1;
    case ByteCoder::Huf:
      for (uint64_t at = 0; at < n; at += HUF_BLOCKSIZE_MAX) {
        const auto size = GetVarint(p);
        p += size == 0 ? std::min<uint64_t>(HUF_BLOCKSIZE_MAX, n - at) : size;
      }
      return p;
    case ByteCoder::Fse:
    case ByteCoder::Pivco: {
      const auto size = GetVarint(p);
      return p + size;
    }
  }
  throw std::runtime_error{"bytes: unknown coder"};
}

bool PivcoLengths(std::span<const uint32_t, 256> freq,
                  std::span<uint8_t, 256> lengths) {
  std::vector<uint8_t> work(ZXC_HUF_BUILD_SCRATCH_SIZE);
  return zxc_huf_build_code_lengths(freq.data(), lengths.data(), work.data(),
                                    ZXC_HUF_MAX_CODE_LEN_ULTRA) == ZXC_OK;
}

}  // namespace

void PutVarint(std::string& out, uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<char>(v | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(v));
}

uint64_t GetVarint(const uint8_t*& p) {
  uint64_t v = 0;
  for (unsigned shift = 0;; shift += 7) {
    const auto byte = *p++;
    v |= static_cast<uint64_t>(byte & 0x7F) << shift;
    if ((byte & 0x80) == 0) {
      return v;
    }
  }
}

void EncodeBytes(ByteCoder coder, std::span<const uint8_t> bytes,
                 std::string& out) {
  const auto n = bytes.size();
  if (n == 0) {
    out.push_back(static_cast<char>(ByteCoder::Raw));
    PutVarint(out, 0);
    return;
  }
  if (absl::c_all_of(bytes, [&](uint8_t b) { return b == bytes[0]; })) {
    out.push_back(static_cast<char>(ByteCoder::Rle));
    PutVarint(out, n);
    out.push_back(static_cast<char>(bytes[0]));
    return;
  }
  if (coder == ByteCoder::Huf && n >= kPivcoMin) {
    coder = ByteCoder::Pivco;
  }
  std::string packed;
  if (coder == ByteCoder::Pivco) {
    std::array<uint32_t, 256> freq{};
    for (const auto b : bytes) {
      ++freq[b];
    }
    std::array<uint8_t, 256> lengths{};
    if (PivcoLengths(freq, lengths)) {
      std::string section(
        zxc_huf_calc_size(freq.data(), lengths.data(), 1) + ZXC_PAD_SIZE, '\0');
      const auto size = zxc_huf_encode_section(
        bytes.data(), n, freq.data(), lengths.data(),
        reinterpret_cast<uint8_t*>(section.data()), section.size());
      if (size > 0) {
        PutVarint(packed, static_cast<uint64_t>(size));
        packed.append(section.data(), static_cast<size_t>(size));
      }
    }
  } else if (coder == ByteCoder::Huf) {
    alignas(8) std::array<uint64_t, HUF_WORKSPACE_SIZE_U64> wksp;
    std::vector<HUF_CElt> table(HUF_CTABLE_SIZE_ST(HUF_SYMBOLVALUE_MAX));
    std::string chunk(HUF_compressBound(HUF_BLOCKSIZE_MAX), '\0');
    for (size_t at = 0; at < n; at += HUF_BLOCKSIZE_MAX) {
      const auto part =
        bytes.subspan(at, std::min<size_t>(HUF_BLOCKSIZE_MAX, n - at));
      HUF_repeat repeat = HUF_repeat_none;
      const auto size = HUF_compress4X_repeat(
        chunk.data(), chunk.size(), part.data(), part.size(),
        HUF_SYMBOLVALUE_MAX, HUF_TABLELOG_DEFAULT, wksp.data(), sizeof(wksp),
        table.data(), &repeat, HUF_flags_bmi2 | HUF_flags_optimalDepth);
      Check(size, "huf compress");
      PutVarint(packed, size);
      if (size == 0) {
        packed.append(reinterpret_cast<const char*>(part.data()), part.size());
      } else {
        packed.append(chunk.data(), size);
      }
    }
  } else if (coder == ByteCoder::Fse) {
    std::array<unsigned, 256> counts{};
    for (const auto b : bytes) {
      ++counts[b];
    }
    unsigned max_symbol = 255;
    while (counts[max_symbol] == 0) {
      --max_symbol;
    }
    const auto log = FSE_optimalTableLog(kFseMaxLog, n, max_symbol);
    std::array<short, 256> norm;
    Check(FSE_normalizeCount(norm.data(), log, counts.data(), n, max_symbol,
                             n >= 2048),
          "fse normalize");
    packed.resize(FSE_NCountWriteBound(max_symbol, log) + FSE_compressBound(n));
    const auto header = FSE_writeNCount(packed.data(), packed.size(),
                                        norm.data(), max_symbol, log);
    Check(header, "fse header");
    std::vector<FSE_CTable> table(FSE_CTABLE_SIZE_U32(kFseMaxLog, 255));
    std::vector<unsigned> wksp(
      FSE_BUILD_CTABLE_WORKSPACE_SIZE_U32(255, kFseMaxLog));
    Check(FSE_buildCTable_wksp(table.data(), norm.data(), max_symbol, log,
                               wksp.data(), wksp.size() * sizeof(unsigned)),
          "fse table");
    const auto size =
      FSE_compress_usingCTable(packed.data() + header, packed.size() - header,
                               bytes.data(), n, table.data());
    Check(size, "fse compress");
    packed.resize(size == 0 ? 0 : header + size);
    if (!packed.empty()) {
      std::string sized;
      PutVarint(sized, packed.size());
      packed.insert(0, sized);
    }
  }
  if (packed.empty() || packed.size() >= n) {
    out.push_back(static_cast<char>(ByteCoder::Raw));
    PutVarint(out, n);
    out.append(reinterpret_cast<const char*>(bytes.data()), n);
    return;
  }
  out.push_back(static_cast<char>(coder));
  PutVarint(out, n);
  out += packed;
}

size_t DecodeBytes(const uint8_t* in, std::span<uint8_t> bytes) {
  if ((in[0] & kPagedTag) != 0) {
    PagedBytes paged;
    const auto* end = paged.Open(in, 0, true);
    if (paged.Size() != bytes.size()) {
      throw std::runtime_error{"bytes: count mismatch"};
    }
    paged.All(bytes.data());
    return static_cast<size_t>(end - in);
  }
  const auto* p = in;
  const auto coder = static_cast<ByteCoder>(*p++);
  const auto n = GetVarint(p);
  if (n != bytes.size()) {
    throw std::runtime_error{"bytes: count mismatch"};
  }
  switch (coder) {
    case ByteCoder::Raw:
      std::memcpy(bytes.data(), p, n);
      p += n;
      break;
    case ByteCoder::Rle:
      std::memset(bytes.data(), *p++, n);
      break;
    case ByteCoder::Huf: {
      HUF_CREATE_STATIC_DTABLEX2(dtable, HUF_TABLELOG_MAX);
      alignas(8) std::array<uint32_t, HUF_DECOMPRESS_WORKSPACE_SIZE_U32> wksp;
      for (size_t at = 0; at < n; at += HUF_BLOCKSIZE_MAX) {
        const auto len = std::min<size_t>(HUF_BLOCKSIZE_MAX, n - at);
        const auto size = GetVarint(p);
        if (size == 0) {
          std::memcpy(bytes.data() + at, p, len);
          p += len;
        } else if (size == 1) {
          std::memset(bytes.data() + at, *p++, len);
        } else {
          Check(HUF_decompress4X_hufOnly_wksp(dtable, bytes.data() + at, len, p,
                                              size, wksp.data(), sizeof(wksp),
                                              HUF_flags_bmi2),
                "huf decompress");
          p += size;
        }
      }
      break;
    }
    case ByteCoder::Fse: {
      const auto size = GetVarint(p);
      static thread_local std::vector<unsigned> wksp(
        FSE_DECOMPRESS_WKSP_SIZE_U32(kFseMaxLog, 255));
      const auto got = FSE_decompress_wksp_bmi2(
        bytes.data(), n, p, size, kFseMaxLog, wksp.data(),
        wksp.size() * sizeof(unsigned), 1);
      Check(got, "fse decompress");
      if (got != n) {
        throw std::runtime_error{"fse: short output"};
      }
      p += size;
      break;
    }
    case ByteCoder::Pivco: {
      const auto size = GetVarint(p);
      static thread_local std::vector<uint8_t> work;
      work.resize(2 * n + ZXC_PAD_SIZE + ZXC_PIVCO_SCRATCH_PAD);
      auto* out = work.data();
      if (zxc_huf_decode_section(p, size, out, n, out + n + ZXC_PAD_SIZE) !=
          ZXC_OK) {
        throw std::runtime_error{"pivco: corrupt stream"};
      }
      std::memcpy(bytes.data(), out, n);
      p += size;
      break;
    }
  }
  return static_cast<size_t>(p - in);
}

void EncodePagedBytes(ByteCoder coder, std::span<const uint8_t> bytes,
                      uint32_t page, std::string& out) {
  CheckPage(page);
  const auto n = bytes.size();
  if (page == 0 || n <= page ||
      (coder != ByteCoder::Huf && coder != ByteCoder::Fse) ||
      absl::c_all_of(bytes, [&](uint8_t b) { return b == bytes[0]; })) {
    EncodeBytes(coder, bytes, out);
    return;
  }
  if (coder == ByteCoder::Huf && page >= kPivcoMin) {
    coder = ByteCoder::Pivco;
  }
  std::array<unsigned, 256> counts{};
  for (const auto b : bytes) {
    ++counts[b];
  }
  unsigned max_symbol = 255;
  while (counts[max_symbol] == 0) {
    --max_symbol;
  }
  std::string table;
  std::vector<HUF_CElt> huf;
  std::vector<FSE_CTable> fse;
  zxc_pivco_tree_t tree;
  std::array<uint32_t, 256> codes{};
  std::array<uint8_t, 256> lengths{};
  if (coder == ByteCoder::Pivco) {
    if (!PivcoLengths(counts, lengths)) {
      EncodeBytes(ByteCoder::Raw, bytes, out);
      return;
    }
    table.resize(ZXC_HUF_TABLE_SIZE);
    auto* packed = reinterpret_cast<uint8_t*>(table.data());
    zxc_huf_pack_lengths(lengths.data(), packed);
    if (zxc_huf_dict_tree_build(packed, &tree, codes.data(), lengths.data()) !=
        ZXC_OK) {
      EncodeBytes(ByteCoder::Raw, bytes, out);
      return;
    }
  } else if (coder == ByteCoder::Huf) {
    alignas(8) std::array<uint64_t, HUF_WORKSPACE_SIZE_U64> wksp;
    huf.resize(HUF_CTABLE_SIZE_ST(HUF_SYMBOLVALUE_MAX));
    const auto log = HUF_optimalTableLog(HUF_TABLELOG_DEFAULT, n, max_symbol,
                                         wksp.data(), sizeof(wksp), huf.data(),
                                         counts.data(), HUF_flags_optimalDepth);
    const auto bits = HUF_buildCTable_wksp(
      huf.data(), counts.data(), max_symbol, log, wksp.data(), sizeof(wksp));
    Check(bits, "huf table");
    table.resize(HUF_CTABLEBOUND);
    const auto size = HUF_writeCTable_wksp(
      table.data(), table.size(), huf.data(), max_symbol,
      static_cast<unsigned>(bits), wksp.data(), sizeof(wksp));
    Check(size, "huf header");
    table.resize(size);
  } else {
    const auto log = FSE_optimalTableLog(kFseMaxLog, n, max_symbol);
    std::array<short, 256> norm;
    Check(FSE_normalizeCount(norm.data(), log, counts.data(), n, max_symbol,
                             n >= 2048),
          "fse normalize");
    table.resize(FSE_NCountWriteBound(max_symbol, log));
    const auto size =
      FSE_writeNCount(table.data(), table.size(), norm.data(), max_symbol, log);
    Check(size, "fse header");
    table.resize(size);
    fse.resize(FSE_CTABLE_SIZE_U32(kFseMaxLog, 255));
    std::vector<unsigned> wksp(
      FSE_BUILD_CTABLE_WORKSPACE_SIZE_U32(255, kFseMaxLog));
    Check(FSE_buildCTable_wksp(fse.data(), norm.data(), max_symbol, log,
                               wksp.data(), wksp.size() * sizeof(unsigned)),
          "fse table");
  }
  const auto pages = PageCount(n, page);
  std::vector<uint64_t> sizes(pages);
  std::string data;
  std::string buf(HUF_compressBound(page) + FSE_compressBound(page), '\0');
  for (size_t k = 0; k < pages; ++k) {
    const auto part =
      bytes.subspan(k * page, std::min<size_t>(page, n - k * page));
    if (absl::c_all_of(part, [&](uint8_t b) { return b == part[0]; })) {
      data.push_back(static_cast<char>(part[0]));
      sizes[k] = 1;
      continue;
    }
    size_t size = 0;
    if (part.size() >= kMinPage) {
      if (coder == ByteCoder::Fse) {
        size = FSE_compress_usingCTable(buf.data(), buf.size(), part.data(),
                                        part.size(), fse.data());
      } else if (coder == ByteCoder::Pivco) {
        std::array<uint32_t, 256> freq{};
        for (const auto b : part) {
          ++freq[b];
        }
        const auto got = zxc_huf_encode_section_dict(
          part.data(), part.size(), freq.data(), lengths.data(), &tree,
          codes.data(), reinterpret_cast<uint8_t*>(buf.data()), buf.size());
        size = got > 0 ? static_cast<size_t>(got) : 0;
      } else if (part.size() >= kQuadHuf) {
        size =
          HUF_compress4X_usingCTable(buf.data(), buf.size(), part.data(),
                                     part.size(), huf.data(), HUF_flags_bmi2);
      } else {
        size =
          HUF_compress1X_usingCTable(buf.data(), buf.size(), part.data(),
                                     part.size(), huf.data(), HUF_flags_bmi2);
      }
      Check(size, "page compress");
    }
    if (size <= 1 || size >= part.size()) {
      data.append(reinterpret_cast<const char*>(part.data()), part.size());
      sizes[k] = part.size();
    } else {
      data.append(buf.data(), size);
      sizes[k] = size;
    }
  }
  std::string index;
  PutSteps(sizes, index);
  if (2 + VarintSize(table.size()) + table.size() + index.size() +
        data.size() >=
      n) {
    EncodeBytes(ByteCoder::Raw, bytes, out);
    return;
  }
  out.push_back(static_cast<char>(static_cast<uint8_t>(coder) | kPagedTag));
  PutVarint(out, n);
  out.push_back(static_cast<char>(std::countr_zero(page)));
  PutVarint(out, table.size());
  out += table;
  out += index;
  out += data;
}

void PutSteps(std::span<const uint64_t> steps, std::string& out) {
  int64_t lo = 0;
  int64_t hi = 0;
  if (!steps.empty()) {
    lo = hi = static_cast<int64_t>(steps[0]);
  }
  for (const auto step : steps) {
    lo = std::min(lo, static_cast<int64_t>(step));
    hi = std::max(hi, static_cast<int64_t>(step));
  }
  PutVarint(out, ZigZag(lo));
  const auto width =
    BitWidth(static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo));
  out.push_back(static_cast<char>(width));
  std::string bits;
  BitWriter w{bits};
  for (const auto step : steps) {
    w.Put(step - static_cast<uint64_t>(lo), width);
  }
  w.Finish();
  out.append(bits, 0, (steps.size() * width + 7) / 8);
}

const uint8_t* GetStarts(const uint8_t* in, size_t steps, uint64_t first,
                         std::vector<uint64_t>& starts) {
  const auto* p = in;
  const auto min = static_cast<uint64_t>(UnZigZag(GetVarint(p)));
  const unsigned width = *p++;
  starts.resize(steps + 1);
  auto* s = starts.data();
  s[0] = first;
  for (size_t k = 0; k < steps; ++k) {
    s[k + 1] = s[k] + min + ReadBits(p, k * width, width);
  }
  return p + (steps * width + 7) / 8;
}

const uint8_t* SkipSteps(const uint8_t* in, size_t steps) {
  const auto* p = in;
  GetVarint(p);
  const unsigned width = *p++;
  return p + (steps * width + 7) / 8;
}

const uint8_t* PagedBytes::Open(const uint8_t* in, uint64_t page, bool scan) {
  const auto* p = in;
  const auto tag = *p++;
  _in = in;
  _coder = static_cast<ByteCoder>(static_cast<uint8_t>(tag & ~kPagedTag));
  _paged = (tag & kPagedTag) != 0;
  _size = GetVarint(p);
  if (!_paged) {
    _page = page == 0 ? std::max<uint64_t>(_size, 1) : page;
    _data = p;
    if (_size > _page &&
        (_coder == ByteCoder::Huf || _coder == ByteCoder::Fse ||
         _coder == ByteCoder::Pivco)) {
      throw std::runtime_error{"bytes: unpaged stream in a paged leaf"};
    }
    return SkipBytes(in);
  }
  _page = PageSizeOf(*p++);
  if (page != 0 && page != _page) {
    throw std::runtime_error{"bytes: page size mismatch"};
  }
  const auto table_size = GetVarint(p);
  const auto* table = p;
  p = GetStarts(p + table_size, PageCount(_size, _page), 0, _starts);
  _data = p;
  if (_coder == ByteCoder::Huf) {
    _table.resize(HUF_DTABLE_SIZE(HUF_TABLELOG_MAX));
    const auto span = std::min<uint64_t>(_size, HUF_BLOCKSIZE_MAX);
    const bool x2 = scan && _page >= kQuadHuf &&
                    HUF_selectDecoder(span, _starts.back() * span / _size) != 0;
    _table[0] = (x2 ? HUF_TABLELOG_MAX : HUF_TABLELOG_MAX - 1) * 0x01000001U;
    alignas(8) std::array<uint32_t, HUF_DECOMPRESS_WORKSPACE_SIZE_U32> wksp;
    const auto read =
      x2 ? HUF_readDTableX2_wksp(_table.data(), table, table_size, wksp.data(),
                                 sizeof(wksp), HUF_flags_bmi2)
         : HUF_readDTableX1_wksp(_table.data(), table, table_size, wksp.data(),
                                 sizeof(wksp), HUF_flags_bmi2);
    Check(read, "huf dtable");
  } else if (_coder == ByteCoder::Pivco) {
    if (table_size != ZXC_HUF_TABLE_SIZE) {
      throw std::runtime_error{"pivco: bad table"};
    }
    _table.resize((sizeof(zxc_pivco_tree_t) + sizeof(uint32_t) - 1) /
                  sizeof(uint32_t));
    std::array<uint32_t, 256> codes;
    std::array<uint8_t, 256> lengths;
    if (zxc_huf_dict_tree_build(
          table, reinterpret_cast<zxc_pivco_tree_t*>(_table.data()),
          codes.data(), lengths.data()) != ZXC_OK) {
      throw std::runtime_error{"pivco: bad table"};
    }
  } else {
    std::array<short, 256> norm;
    unsigned max_symbol = 255;
    unsigned log = 0;
    Check(FSE_readNCount(norm.data(), &max_symbol, &log, table, table_size),
          "fse header");
    if (log > kFseMaxLog) {
      throw std::runtime_error{"fse: table too large"};
    }
    _table.resize(FSE_DTABLE_SIZE_U32(kFseMaxLog));
    std::array<unsigned, FSE_BUILD_DTABLE_WKSP_SIZE_U32(kFseMaxLog, 255)> wksp;
    Check(FSE_buildDTable_wksp(_table.data(), norm.data(), max_symbol, log,
                               wksp.data(), sizeof(wksp)),
          "fse dtable");
    _fast =
      reinterpret_cast<const FSE_DTableHeader*>(_table.data())->fastMode != 0;
  }
  return _data + _starts.back();
}

void PagedBytes::Page(size_t k, uint8_t* out) const {
  const auto begin = k * _page;
  const auto len = std::min(_page, _size - begin);
  if (!_paged) {
    switch (_coder) {
      case ByteCoder::Raw:
        std::memcpy(out, _data + begin, len);
        return;
      case ByteCoder::Rle:
        std::memset(out, *_data, len);
        return;
      default:
        DecodeBytes(_in, {out, _size});
        return;
    }
  }
  const auto* src = _data + _starts[k];
  const auto stored = _starts[k + 1] - _starts[k];
  if (stored == len) {
    std::memcpy(out, src, len);
  } else if (stored == 1) {
    std::memset(out, *src, len);
  } else if (_coder == ByteCoder::Huf) {
    Check(len >= kQuadHuf
            ? HUF_decompress4X_usingDTable(out, len, src, stored, _table.data(),
                                           HUF_flags_bmi2)
            : HUF_decompress1X_usingDTable(out, len, src, stored, _table.data(),
                                           HUF_flags_bmi2),
          "huf page");
  } else if (_coder == ByteCoder::Pivco) {
    static thread_local std::vector<uint8_t> spill;
    spill.resize(2 * len + ZXC_PAD_SIZE + ZXC_PIVCO_SCRATCH_PAD);
    if (zxc_huf_decode_section_dict(
          src, stored, spill.data(), len,
          reinterpret_cast<const zxc_pivco_tree_t*>(_table.data()),
          spill.data() + len + ZXC_PAD_SIZE) != ZXC_OK) {
      throw std::runtime_error{"pivco: corrupt page"};
    }
    std::memcpy(out, spill.data(), len);
  } else {
    const auto got = _fast
                       ? FseDecode<true>(out, len, src, stored, _table.data())
                       : FseDecode<false>(out, len, src, stored, _table.data());
    if (got != len) {
      throw std::runtime_error{"fse: short page"};
    }
  }
}

bool PagedBytes::Interleaved() const noexcept {
  return _paged && _coder == ByteCoder::Huf && _page < kQuadHuf;
}

bool PagedBytes::Interleave(std::span<const size_t, kBatch> pages,
                            std::span<uint8_t* const, kBatch> outs,
                            size_t count) const {
  std::array<const uint8_t*, kBatch> src;
  std::array<size_t, kBatch> size;
  std::array<uint8_t*, kBatch> dst;
  for (size_t s = 0; s < kBatch; ++s) {
    const auto page = pages[s];
    size[s] = _starts[page + 1] - _starts[page];
    src[s] = _data + _starts[page];
    dst[s] = outs[s];
    if (size[s] <= 1 || size[s] == _page || (page + 1) * _page > _size) {
      return false;
    }
  }
  HufStreams<kBatch>(_table.data(), src, size, dst, count, count == _page);
  return true;
}

size_t PagedBytes::Pages(std::span<const size_t, kBatch> pages,
                         std::span<uint8_t* const, kBatch> outs,
                         size_t count) const {
  count = std::min<size_t>(_page, (count + 3) / 4 * 4);
  if (Interleaved() && Interleave(pages, outs, count)) {
    return count;
  }
  for (size_t s = 0; s < kBatch; ++s) {
    Page(pages[s], outs[s]);
  }
  return _page;
}

void PagedBytes::All(uint8_t* out) const {
  if (!_paged) {
    DecodeBytes(_in, {out, _size});
    return;
  }
  const auto pages = _starts.size() - 1;
  size_t k = 0;
  if (Interleaved()) {
    for (; k + kBatch <= pages; k += kBatch) {
      const std::array<size_t, kBatch> batch{k, k + 1, k + 2, k + 3};
      const std::array<uint8_t*, kBatch> outs{
        out + k * _page, out + (k + 1) * _page, out + (k + 2) * _page,
        out + (k + 3) * _page};
      Pages(batch, outs, _page);
    }
  }
  for (; k < pages; ++k) {
    Page(k, out + k * _page);
  }
}

void PagedBytes::Start(size_t k, uint8_t* out) {
  const auto begin = k * _page;
  _out = out;
  _len = std::min(_page, _size - begin);
  _done = 0;
  _how = 0;
  if (_paged) {
    const auto stored = _starts[k + 1] - _starts[k];
    const auto* src = _data + _starts[k];
    const bool coded = stored != _len && stored > 1;
    auto* bits = reinterpret_cast<BIT_DStream_t*>(_stream.data());
    if (coded && _coder == ByteCoder::Huf && _len < kQuadHuf) {
      Check(BIT_initDStream(bits, src, stored), "huf page");
      _how = 1;
      return;
    }
    if (coded && _coder == ByteCoder::Fse) {
      static_assert(sizeof(BIT_DStream_t) + 2 * sizeof(FSE_DState_t) <=
                    sizeof(_stream));
      Check(BIT_initDStream(bits, src, stored), "fse page");
      auto* states =
        reinterpret_cast<FSE_DState_t*>(_stream.data() + sizeof(BIT_DStream_t));
      const auto* table = reinterpret_cast<const FSE_DTable*>(_table.data());
      FSE_initDState(&states[0], bits, table);
      FSE_initDState(&states[1], bits, table);
      _how = 2;
      return;
    }
  }
  Page(k, out);
  _done = _len;
}

size_t PagedBytes::Advance(size_t target) {
  target = std::min(target, _len);
  if (_done >= target) {
    return _done;
  }
  auto& bits = *reinterpret_cast<BIT_DStream_t*>(_stream.data());
  if (_how == 1) {
    const unsigned log = reinterpret_cast<const uint8_t*>(_table.data())[2];
    const auto* cells = reinterpret_cast<const HufCell*>(_table.data() + 1);
    const auto end = std::min(_len, (target + 3) / 4 * 4);
    for (auto j = _done; j < end; j += 4) {
      BIT_reloadDStream(&bits);
      const auto step = std::min<size_t>(4, _len - j);
      for (size_t t = 0; t < step; ++t) {
        const auto v = BIT_lookBitsFast(&bits, log);
        BIT_skipBits(&bits, cells[v].bits);
        _out[j + t] = cells[v].symbol;
      }
    }
    _done = end;
    return _done;
  }
  auto* states =
    reinterpret_cast<FSE_DState_t*>(_stream.data() + sizeof(BIT_DStream_t));
  const auto end = std::min(_len, (target + 1) / 2 * 2);
  for (auto j = _done; j < end; ++j) {
    if ((j & 1) == 0) {
      BIT_reloadDStream(&bits);
    }
    _out[j] = _fast ? FSE_decodeSymbolFast(&states[j & 1], &bits)
                    : FSE_decodeSymbol(&states[j & 1], &bits);
  }
  _done = end;
  return _done;
}

uint64_t LeafCursor::Base(uint64_t m) const noexcept {
  return _min + ReadBits(_bases, m * _base_width, _base_width);
}

const uint8_t* LeafCursor::Open(const uint8_t* in, uint64_t page) {
  const auto tag = in[0];
  _leaf = static_cast<uint8_t>(tag & ~kPagedTag);
  _paged = (tag & kPagedTag) != 0;
  const auto* p = in + 1;
  _count = GetVarint(p);
  _cached = SIZE_MAX;
  _ready = 0;
  _batched = false;
  _slot_page.fill(SIZE_MAX);
  _page = page == 0 ? std::max<uint64_t>(_count, 1) : page;
  if (_count == 0) {
    return p;
  }
  if (Packed()) {
    uint64_t patch_min = 0;
    uint64_t exceptions = 0;
    if (static_cast<Leaf>(_leaf) == Leaf::Patched) {
      patch_min = GetVarint(p);
      _patch_width = *p++;
      exceptions = GetVarint(p);
      if (GetVarint(p) != _count) {
        throw std::runtime_error{"patched: count mismatch"};
      }
    }
    const Miniblocks minis{p, _count};
    _min = minis.min + patch_min;
    _widths = minis.widths;
    _base_width = minis.base_width;
    _bases = minis.bases;
    _data = minis.data;
    const auto n = minis.Size();
    _offsets.resize(n + 1);
    _offsets[0] = 0;
    for (uint64_t m = 0; m < n; ++m) {
      _offsets[m + 1] =
        _offsets[m] +
        duckdb::BitpackingPrimitives::GetRequiredSize(
          std::min<uint64_t>(kMiniblock, _count - m * kMiniblock), _widths[m]);
    }
    p = _data + _offsets[n] + kPadding;
    _patch_starts.clear();
    _patch_bits = nullptr;
    if (exceptions != 0) {
      PatchLayout layout;
      p = ReadPatchLayout(p, _count, exceptions, layout);
      _patch_bits = layout.bits;
      _patch_high_width = layout.high_width;
      _patch_locals = layout.locals;
      _patch_highs = layout.highs;
      _patch_starts.resize(n + 1);
      _patch_starts[0] = 0;
      for (uint64_t m = 0; m < n; ++m) {
        _patch_starts[m + 1] =
          _patch_starts[m] +
          ReadBits(layout.bits, m * layout.count_width, layout.count_width);
      }
    }
    return p;
  }
  if (_paged) {
    const auto stored = PageSizeOf(*p++);
    if (page != 0 && page != stored) {
      throw std::runtime_error{"leaf: page size mismatch"};
    }
    _page = stored;
  } else if (_count > _page) {
    throw std::runtime_error{"leaf: unpaged stream in a paged block"};
  }
  BinTable table;
  p = table.Read(p, 0, _lowers.data(), _bin_widths.data());
  _bins = table.size;
  _top = table.top;
  _uniform = table.uniform;
  if (_buf.size() < _page + kGroup) {
    _buf.resize(_page + kGroup);
  }
  uint64_t bits = 0;
  if (_bins == 1) {
    _bits = p;
    bits = _count * _top;
  } else if (_paged) {
    p = _ids.Open(p, _page, false);
    if (!_uniform) {
      p = GetStarts(p, PageCount(_count, _page), 0, _bit_starts);
    }
    _bits = p;
    bits = _uniform ? _count * _top : _bit_starts.back();
    _batched = _ids.Interleaved();
    if (_id_page.size() < _page) {
      _id_page.resize(_page);
    }
  } else {
    if (_id_page.size() < _count) {
      _id_page.resize(_count);
    }
    p += DecodeBytes(p, {_id_page.data(), _count});
    _bits = p;
    bits = UnpackBins(_bits, 0, _id_page.data(), _lowers.data(),
                      _bin_widths.data(), _top, {_buf.data(), _count});
    _cached = 0;
    _ready = _count;
  }
  return _bits + (bits + 63) / 64 * 8 + kPadding;
}

uint64_t LeafCursor::BitStart(size_t k) const noexcept {
  return _uniform ? k * _page * _top : _bit_starts[k];
}

void LeafCursor::Prefetch(std::span<const size_t, PagedBytes::kBatch> pages,
                          std::span<const size_t, PagedBytes::kBatch> counts) {
  if (!_batched) {
    return;
  }
  constexpr auto kBatch = PagedBytes::kBatch;
  const auto stride = _page + kGroup;
  if (_slots.size() < kBatch * stride) {
    _slots.resize(kBatch * stride);
    _slot_ids.resize(kBatch * _page);
  }
  std::array<uint8_t*, kBatch> ids;
  for (size_t s = 0; s < kBatch; ++s) {
    ids[s] = _slot_ids.data() + s * _page;
  }
  const auto decoded = _ids.Pages(pages, ids, std::ranges::max(counts));
  for (size_t s = 0; s < kBatch; ++s) {
    const auto k = pages[s];
    const auto len = std::min({_page, _count - k * _page, decoded});
    UnpackBins(_bits, BitStart(k), ids[s], _lowers.data(), _bin_widths.data(),
               _top, {_slots.data() + s * stride, len});
    _slot_page[s] = k;
    _slot_ready[s] = len;
  }
}

std::span<const uint64_t> LeafCursor::Prefix(size_t k, size_t count) {
  for (size_t s = 0; s < PagedBytes::kBatch; ++s) {
    if (_slot_page[s] == k && count <= _slot_ready[s]) {
      return {_slots.data() + s * (_page + kGroup), count};
    }
  }
  const auto begin = k * _page;
  const auto len = std::min(_page, _count - begin);
  count = std::min<size_t>(count, len);
  if (_buf.size() < _page + kGroup) {
    _buf.resize(_page + kGroup);
  }
  if (_cached != k) {
    _cached = k;
    _ready = 0;
    if (!Packed() && _bins > 1) {
      _bitpos = BitStart(k);
      if (count == len) {
        _ids.Page(k, _id_page.data());
        _bitpos = UnpackBins(_bits, _bitpos, _id_page.data(), _lowers.data(),
                             _bin_widths.data(), _top, {_buf.data(), len});
        _ready = len;
      } else {
        _ids.Start(k, _id_page.data());
      }
    }
  }
  if (_ready < count) {
    if (Packed()) {
      const auto want = std::min<size_t>(len, (count + 7) & ~size_t{7});
      Unpack(begin + _ready, {_buf.data() + _ready, want - _ready});
      _ready = want;
    } else if (_bins == 1) {
      UnpackFixed(_bits, (begin + _ready) * _top, _lowers[0], _top,
                  {_buf.data() + _ready, count - _ready});
      _ready = count;
    } else {
      const auto have = _ids.Advance(count);
      _bitpos = UnpackBins(_bits, _bitpos, _id_page.data() + _ready,
                           _lowers.data(), _bin_widths.data(), _top,
                           {_buf.data() + _ready, have - _ready});
      _ready = have;
    }
  }
  return {_buf.data(), count};
}

void LeafCursor::Unpack(uint64_t begin, std::span<uint64_t> out) {
  auto* dst = out.data();
  const auto end = begin + out.size();
  for (auto pos = begin; pos < end;) {
    const auto m = pos / kMiniblock;
    const auto take = std::min({end, (m + 1) * kMiniblock, _count}) - pos;
    const auto width = _widths[m];
    const auto base = Base(m);
    if (width == 0) {
      std::fill_n(dst, take, base);
    } else {
      const auto bit = (pos % kMiniblock) * width;
      const auto* src = _data + _offsets[m] + bit / 8;
      if (bit % 8 == 0) {
        UnpackAdd(src, _data + _offsets[m + 1] + kPadding, dst, take, width,
                  base);
      } else {
        for (size_t j = 0; j < take; ++j) {
          dst[j] = base + ReadBits(_data + _offsets[m], bit + j * width, width);
        }
      }
    }
    dst += take;
    pos += take;
  }
  Patch(begin, out);
}

std::span<const uint64_t> LeafCursor::Page(size_t k) {
  return Prefix(k, std::min(_page, _count - k * _page));
}

bool LeafCursor::Bounds(uint64_t begin, uint64_t count, uint64_t& lo,
                        uint64_t& hi) const noexcept {
  if (static_cast<Leaf>(_leaf) != Leaf::Bitpack || count == 0) {
    return false;
  }
  lo = UINT64_MAX;
  hi = 0;
  for (auto m = begin / kMiniblock; m * kMiniblock < begin + count; ++m) {
    const auto base = Base(m);
    const unsigned width = _widths[m];
    lo = std::min(lo, base);
    hi = std::max(
      hi, width >= 64 ? UINT64_MAX : base + ((uint64_t{1} << width) - 1));
  }
  return true;
}

void LeafCursor::Read(uint64_t begin, std::span<uint64_t> out) {
  if (Packed()) {
    Unpack(begin, out);
    return;
  }
  for (size_t i = 0; i < out.size();) {
    const auto row = begin + i;
    const auto k = static_cast<size_t>(row / _page);
    const auto j = static_cast<size_t>(row - k * _page);
    const auto take = std::min<size_t>(out.size() - i, _page - j);
    const auto page = Prefix(k, j + take);
    std::copy_n(page.data() + j, take, out.data() + i);
    i += take;
  }
}

bool LeafCursor::Packed() const noexcept {
  return static_cast<Leaf>(_leaf) == Leaf::Bitpack ||
         static_cast<Leaf>(_leaf) == Leaf::Patched;
}

bool LeafCursor::Constant(uint64_t& value) const noexcept {
  if (!Packed() || _count == 0 || _patch_bits != nullptr || _base_width != 0) {
    return false;
  }
  const auto minis = (_count + kMiniblock - 1) / kMiniblock;
  if (std::any_of(_widths, _widths + minis, [](uint8_t w) { return w != 0; })) {
    return false;
  }
  value = _min;
  return true;
}

void LeafCursor::Patch(uint64_t begin, std::span<uint64_t> out) const {
  if (_patch_bits == nullptr || out.empty()) {
    return;
  }
  const auto end = begin + out.size();
  const auto apply = [&]<bool kWide>() {
    for (auto m = begin / kMiniblock; m * kMiniblock < end; ++m) {
      const auto first = m * kMiniblock;
      auto lo = _patch_starts[m];
      const auto hi = _patch_starts[m + 1];
      if (begin > first) {
        lo = PatchBound(lo, hi, begin - first);
      }
      const bool partial = first + kMiniblock > end;
      auto local_bit = _patch_locals + lo * kLocalBits;
      auto high_bit = _patch_highs + lo * _patch_high_width;
      for (auto k = lo; k < hi; ++k) {
        const auto local = ReadBits<false>(_patch_bits, local_bit, kLocalBits);
        if (partial && first + local >= end) {
          break;
        }
        out[first + local - begin] +=
          ReadBits<kWide>(_patch_bits, high_bit, _patch_high_width)
          << _patch_width;
        local_bit += kLocalBits;
        high_bit += _patch_high_width;
      }
    }
  };
  if (_patch_high_width <= kNarrowBits) {
    apply.template operator()<false>();
  } else {
    apply.template operator()<true>();
  }
}

void LeafCursor::GatherSorted(std::span<const uint32_t> rows,
                              std::span<uint64_t> out) {
  for (size_t j = 0; j < rows.size();) {
    const auto m = rows[j] / kMiniblock;
    auto last = j + 1;
    while (last < rows.size() && rows[last] / kMiniblock == m) {
      ++last;
    }
    const auto begin = m * kMiniblock;
    if ((last - j) * kDenseMiniblock >= kMiniblock) {
      const auto take = std::min<uint64_t>(kMiniblock, _count - begin);
      if (_buf.size() < kMiniblock) {
        _buf.resize(kMiniblock);
      }
      _cached = SIZE_MAX;
      Unpack(begin, {_buf.data(), take});
      for (; j < last; ++j) {
        out[j] = _buf[rows[j] - begin];
      }
      continue;
    }
    const unsigned width = _widths[m];
    const auto base = Base(m);
    const auto* data = _data + _offsets[m];
    auto k = _patch_bits != nullptr ? _patch_starts[m] : 0;
    const auto end = _patch_bits != nullptr ? _patch_starts[m + 1] : 0;
    for (; j < last; ++j) {
      const auto local = rows[j] - begin;
      auto v = base + ReadBits(data, local * width, width);
      uint64_t at = 0;
      while (k < end &&
             (at = ReadBits(_patch_bits, _patch_locals + k * kLocalBits,
                            kLocalBits)) < local) {
        ++k;
      }
      if (k < end && at == local) {
        v += ReadBits(_patch_bits, _patch_highs + k * _patch_high_width,
                      _patch_high_width)
             << _patch_width;
      }
      out[j] = v;
    }
  }
}

uint64_t LeafCursor::PatchBound(uint64_t lo, uint64_t hi,
                                uint64_t local) const noexcept {
  auto n = hi - lo;
  if (n == 0) {
    return lo;
  }
  const auto at = [&](uint64_t k) {
    return ReadBits(_patch_bits, _patch_locals + k * kLocalBits, kLocalBits);
  };
  while (n > 1) {
    const auto half = n / 2;
    lo = Pick(at(lo + half) < local, lo + half, lo);
    n -= half;
  }
  return lo + (at(lo) < local ? 1 : 0);
}

uint64_t LeafCursor::PatchAt(uint64_t i) const noexcept {
  const auto m = i / kMiniblock;
  const auto local = i % kMiniblock;
  const auto hi = _patch_starts[m + 1];
  const auto k = PatchBound(_patch_starts[m], hi, local);
  if (k == hi || ReadBits(_patch_bits, _patch_locals + k * kLocalBits,
                          kLocalBits) != local) {
    return 0;
  }
  return ReadBits(_patch_bits, _patch_highs + k * _patch_high_width,
                  _patch_high_width)
         << _patch_width;
}

uint64_t LeafCursor::At(uint64_t i) {
  if (Packed()) {
    const auto m = i / kMiniblock;
    const unsigned width = _widths[m];
    auto v =
      Base(m) + ReadBits(_data + _offsets[m], (i % kMiniblock) * width, width);
    if (_patch_bits != nullptr) {
      v += PatchAt(i);
    }
    return v;
  }
  const auto j = i % _page;
  return Prefix(i / _page, j + 1)[j];
}

std::pair<uint64_t, uint64_t> LeafCursor::Pair(uint64_t i) {
  if (!Packed() || i % kMiniblock == kMiniblock - 1) {
    return {At(i), At(i + 1)};
  }
  const auto m = i / kMiniblock;
  const unsigned width = _widths[m];
  const auto base = Base(m);
  const auto* data = _data + _offsets[m];
  const auto bit = (i % kMiniblock) * width;
  auto a = base + ReadBits(data, bit, width);
  auto b = base + ReadBits(data, bit + width, width);
  if (_patch_bits != nullptr) {
    const auto local = i % kMiniblock;
    const auto hi = _patch_starts[m + 1];
    const auto at = [&](uint64_t k) {
      return ReadBits(_patch_bits, _patch_locals + k * kLocalBits, kLocalBits);
    };
    const auto high = [&](uint64_t k) {
      return ReadBits(_patch_bits, _patch_highs + k * _patch_high_width,
                      _patch_high_width)
             << _patch_width;
    };
    auto k = PatchBound(_patch_starts[m], hi, local);
    if (k < hi && at(k) == local) {
      a += high(k);
      ++k;
    }
    if (k < hi && at(k) == local + 1) {
      b += high(k);
    }
  }
  return {a, b};
}

void EncodeLeaf(Leaf leaf, std::span<const uint64_t> latents, std::string& out,
                uint32_t page, uint8_t width) {
  CheckPage(page);
  const bool paged = (leaf == Leaf::BinsHuf || leaf == Leaf::BinsFse) &&
                     page != 0 && latents.size() > page;
  out.push_back(
    static_cast<char>(static_cast<uint8_t>(leaf) | (paged ? kPagedTag : 0)));
  switch (leaf) {
    case Leaf::Bitpack:
      EncodeBitpack(latents, out);
      break;
    case Leaf::BinsHuf:
      EncodeBins(ByteCoder::Huf, latents, paged ? page : 0, out);
      break;
    case Leaf::BinsFse:
      EncodeBins(ByteCoder::Fse, latents, paged ? page : 0, out);
      break;
    case Leaf::Patched:
      EncodePatched(latents, out, width);
      break;
  }
}

void BitpackSizer::Close() noexcept {
  _packed += duckdb::BitpackingPrimitives::GetRequiredSize(
    _fill, PackedWidth(_hi - _lo));
  _min = std::min(_min, _lo);
  _top = std::max(_top, _lo);
  _count += _fill;
  ++_minis;
  _fill = 0;
}

size_t BitpackSizer::Bytes() const noexcept {
  auto all = *this;
  if (all._fill != 0) {
    all.Close();
  }
  const auto varint = [](uint64_t v) {
    return v < 0x80 ? size_t{1} : (std::bit_width(v) + 6) / 7;
  };
  size_t bytes = 1 + varint(all._count);
  if (all._count == 0) {
    return bytes;
  }
  bytes += varint(all._min) + all._minis + 1 + kPadding + all._packed;
  return bytes + (all._minis * BitWidth(all._top - all._min) + 7) / 8;
}

void EncodeLeafSampled(Leaf leaf, std::span<const uint64_t> latents,
                       std::string& out, uint32_t page, uint8_t width) {
  CheckPage(page);
  const bool paged = (leaf == Leaf::BinsHuf || leaf == Leaf::BinsFse) &&
                     page != 0 && latents.size() > page;
  out.push_back(
    static_cast<char>(static_cast<uint8_t>(leaf) | (paged ? kPagedTag : 0)));
  switch (leaf) {
    case Leaf::Bitpack:
      EncodeBitpack(latents, out);
      break;
    case Leaf::BinsHuf:
      EncodeBinsSampled(ByteCoder::Huf, latents, paged ? page : 0, out);
      break;
    case Leaf::BinsFse:
      EncodeBinsSampled(ByteCoder::Fse, latents, paged ? page : 0, out);
      break;
    case Leaf::Patched:
      EncodePatched(latents, out, width);
      break;
  }
}

const uint8_t* GatherLeaf(const uint8_t* in, std::span<const uint32_t> rows,
                          std::span<uint64_t> out, uint64_t base) {
  if (static_cast<Leaf>(in[0]) != Leaf::Bitpack) {
    return nullptr;
  }
  const auto* p = in + 1;
  const auto count = GetVarint(p);
  if (count == 0) {
    return p;
  }
  const Miniblocks minis{p, count};
  uint64_t at = 0;
  uint64_t units = 0;
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto m = rows[i] / kMiniblock;
    for (; at < m; ++at) {
      units += minis.widths[at];
    }
    out[i] = base + minis.Base(m) +
             duckdb::BitpackingPrimitives::UnPackValue<uint64_t>(
               minis.data + units * (kMiniblock / 8), rows[i] % kMiniblock,
               minis.widths[m]);
  }
  const auto* end = minis.data;
  for (uint64_t m = 0; m < minis.Size(); ++m) {
    end += duckdb::BitpackingPrimitives::GetRequiredSize(
      std::min<uint64_t>(kMiniblock, count - m * kMiniblock), minis.widths[m]);
  }
  return end + kPadding;
}

uint64_t BitpackSize(std::span<const uint64_t> lows,
                     std::span<const uint64_t> highs, uint64_t count) {
  if (count == 0) {
    return 1 + VarintSize(0);
  }
  const auto min = *absl::c_min_element(lows);
  uint64_t top = 0;
  uint64_t data = 0;
  for (size_t m = 0; m < lows.size(); ++m) {
    top = std::max(top, lows[m] - min);
    const auto n = std::min<uint64_t>(kMiniblock, count - m * kMiniblock);
    data += duckdb::BitpackingPrimitives::GetRequiredSize(
      n,
      static_cast<duckdb::bitpacking_width_t>(PackedWidth(highs[m] - lows[m])));
  }
  const auto base_width = BitWidth(top);
  return 1 + VarintSize(count) + VarintSize(min) + lows.size() + 1 +
         (lows.size() * base_width + 7) / 8 + data + kPadding;
}

size_t DecodeLeaf(const uint8_t* in, std::span<uint64_t> latents) {
  return DecodeLeaf(in, latents, 0);
}

size_t DecodeLeaf(const uint8_t* in, std::span<uint64_t> latents,
                  uint64_t base) {
  const auto tag = in[0];
  if (static_cast<Leaf>(tag) == Leaf::Bitpack) {
    return 1 + DecodeBitpack(in + 1, latents, base);
  }
  if (static_cast<Leaf>(tag) == Leaf::Patched) {
    return 1 + DecodePatched(in + 1, latents, base);
  }
  return 1 + DecodeBins(in + 1, latents, base, (tag & kPagedTag) != 0);
}

template<typename T>
size_t DecodePackedLeaf(const uint8_t* in, std::span<T> out, uint64_t base,
                        uint64_t scale) {
  if (static_cast<Leaf>(in[0]) == Leaf::Bitpack) {
    return 1 + DecodeBitpack(in + 1, out, base, scale);
  }
  if (static_cast<Leaf>(in[0]) == Leaf::Patched) {
    return 1 + DecodePatched(in + 1, out, base, scale);
  }
  return 0;
}

template size_t DecodePackedLeaf(const uint8_t*, std::span<uint64_t>, uint64_t,
                                 uint64_t);
template size_t DecodePackedLeaf(const uint8_t*, std::span<uint32_t>, uint64_t,
                                 uint64_t);
template size_t DecodePackedLeaf(const uint8_t*, std::span<uint16_t>, uint64_t,
                                 uint64_t);

size_t ConstantLeaf(const uint8_t* in, uint64_t count, uint64_t& value) {
  if (count == 0 || in[0] != static_cast<uint8_t>(Leaf::Bitpack)) {
    return 0;
  }
  const auto* p = in + 1;
  if (GetVarint(p) != count) {
    return 0;
  }
  const Miniblocks minis{p, count};
  if (minis.base_width != 0 ||
      std::any_of(minis.widths, minis.widths + minis.Size(),
                  [](uint8_t w) { return w != 0; })) {
    return 0;
  }
  value = minis.min;
  return static_cast<size_t>(minis.data + kPadding - in);
}

uint64_t GetLeaf(const uint8_t* in, uint64_t count, uint64_t index) {
  if (static_cast<Leaf>(in[0]) == Leaf::Bitpack) {
    return GetBitpack(in + 1, index);
  }
  LeafCursor cursor;
  cursor.Open(in, 0);
  if (cursor.Count() != count) {
    throw std::runtime_error{"leaf: count mismatch"};
  }
  return cursor.At(index);
}

std::string_view LeafName(Leaf leaf) {
  switch (leaf) {
    case Leaf::Bitpack:
      return "bp";
    case Leaf::BinsHuf:
      return "huf";
    case Leaf::BinsFse:
      return "fse";
    case Leaf::Patched:
      return "pt";
  }
  return "?";
}

}  // namespace irs::codecs::preset
