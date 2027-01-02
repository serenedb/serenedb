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

#include <algorithm>
#include <cmath>

#include "iresearch/formats/ivf/quantizers/common.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs::quantizers {
namespace {

float TableMin(const float* tab, size_t n) noexcept {
  auto min = static_cast<float>(HUGE_VAL);
  for (size_t i = 0; i < n; i++) {
    min = std::min(min, tab[i]);
  }
  return min;
}

float TableMax(const float* tab, size_t n) noexcept {
  auto max = static_cast<float>(-HUGE_VAL);
  for (size_t i = 0; i < n; i++) {
    max = std::max(max, tab[i]);
  }
  return max;
}

float LutScale(float max_column_span, float max_sum_span,
               size_t rounded_terms) noexcept {
  const float headroom = 0.5f * static_cast<float>(rounded_terms);
  const float sum_budget = 65535.0f - headroom;
  SDB_ASSERT(sum_budget > 0);
  const float a =
    std::min(max_column_span > 0 ? 255.0f / max_column_span : HUGE_VALF,
             max_sum_span > 0 ? sum_budget / max_sum_span : HUGE_VALF);
  return std::isfinite(a) ? a : 0.0f;
}

using QueriesAxis = ArrayAxis<std::array<size_t, kFastScanQueries>{2, 1}>;

template<size_t NQ>
void Accumulate(const uint8_t* codes, const uint8_t* const* luts, size_t nsq,
                uint16_t* accu) noexcept {
  using U16 = simd::Vec<uint16_t, 16>;
  U16 sums[NQ][4] = {};
  for (size_t sq = 0; sq < nsq; sq += 2) {
    const size_t at = sq * kFastScanKsub;
    const auto c = simd::Load<simd::U8x32>(codes + at);
    const auto lo = c & 15;
    const auto hi = std::bit_cast<simd::U8x32>(std::bit_cast<U16>(c) >> 4) & 15;
    for (size_t q = 0; q < NQ; ++q) {
      const auto table = simd::Load<simd::U8x32>(luts[q] + at);
      const auto r0 = std::bit_cast<U16>(simd::Lookup16PerHalf(table, lo));
      const auto r1 = std::bit_cast<U16>(simd::Lookup16PerHalf(table, hi));
      sums[q][0] += r0;
      sums[q][1] += r0 >> 8;
      sums[q][2] += r1;
      sums[q][3] += r1 >> 8;
    }
  }
  const auto fold = [](U16 even, U16 odd) IRS_FORCE_INLINE {
    const auto e = simd::Halves(even);
    const auto o = simd::Halves(odd);
    return simd::Join(e[0] + e[1], o[0] + o[1]);
  };
  for (size_t q = 0; q < NQ; ++q, accu += kFastScanBbs) {
    const auto& s = sums[q];
    simd::Store(accu, fold(s[0] - (s[1] << 8), s[1]));
    simd::Store(accu + 16, fold(s[2] - (s[3] << 8), s[3]));
  }
}

}  // namespace

void FastScanLut::Build(const float* table,
                        std::span<const FastScanChunk> chunks, size_t ksub) {
  size_t total = 0;
  for (const auto& c : chunks) {
    total += size_t{c.nsq} * ksub;
  }
  _packed.resize(total);
  _step.resize(chunks.size());
  _bias.resize(chunks.size());
  TrackedVector<float> mins;
  size_t moff = 0;
  for (size_t ci = 0; ci != chunks.size(); ++ci) {
    const FastScanChunk& c = chunks[ci];
    const float* lut = table + moff * ksub;
    uint8_t* out = _packed.data() + c.lut_off;
    mins.resize(c.m);
    auto max_span_lut = static_cast<float>(-HUGE_VAL);
    float max_span_dis = 0;
    float b = 0;
    for (size_t i = 0; i < c.m; i++) {
      mins[i] = TableMin(lut + i * ksub, ksub);
      const float span = TableMax(lut + i * ksub, ksub) - mins[i];
      max_span_lut = std::max(max_span_lut, span);
      max_span_dis += span;
      b += mins[i];
    }
    const float a = LutScale(max_span_lut, max_span_dis, c.m);
    for (size_t i = 0; i < c.m; i++) {
      const float* row = lut + i * ksub;
      for (size_t j = 0; j < ksub; j++) {
        out[i * ksub + j] =
          static_cast<uint8_t>(lrintf(floorf((row[j] - mins[i]) * a + 0.5)));
      }
    }
    std::memset(out + size_t{c.m} * ksub, 0, ksub * (c.nsq - c.m));
    _step[ci] = a > 0.f ? 1.f / a : 0.f;
    _bias[ci] = b;
    moff += c.m;
  }
}

void SetPackedNibble(uint8_t* data, uint8_t code, size_t vector_id,
                     size_t sq) noexcept {
  SDB_ASSERT(vector_id < kFastScanBbs);
  const bool shift = vector_id > 15;
  vector_id &= 15;
  size_t address = vector_id < 8 ? vector_id << 1 : ((vector_id - 8) << 1) + 1;
  if ((sq & 1) != 0) {
    address += 16;
  }
  address += (sq >> 1) * kFastScanBbs;
  if (shift) {
    data[address] = static_cast<uint8_t>((code << 4) | (data[address] & 15));
  } else {
    data[address] = static_cast<uint8_t>(code | (data[address] & ~15));
  }
}

void AccumulateFastScan(const uint8_t* codes, const uint8_t* lut, size_t nsq,
                        uint16_t* accu) noexcept {
  Accumulate<1>(codes, &lut, nsq, accu);
}

void AccumulateFastScan(const uint8_t* codes,
                        std::span<const uint8_t* const> luts, size_t nsq,
                        uint16_t* accu) noexcept {
  Resolve<QueriesAxis>(luts.size(), [&]<size_t NQ> {
    Accumulate<NQ>(codes, luts.data(), nsq, accu);
  });
}

}  // namespace irs::quantizers
