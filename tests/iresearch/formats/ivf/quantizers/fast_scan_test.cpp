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

#include <cmath>
#include "iresearch/formats/ivf/quantizers/common.hpp"
#include <random>
#include <vector>

#include "tests/iresearch/tests_shared.hpp"

namespace irs::quantizers {
namespace {

TEST(fast_scan_test, packed_nibbles_match_row_packing) {
  std::mt19937 rng{3};
  for (const size_t nsq : {2, 4, 8, 16, 64}) {
    std::vector<std::vector<uint8_t>> rows(kFastScanBbs,
                                           std::vector<uint8_t>(nsq / 2));
    for (auto& row : rows) {
      for (auto& b : row) {
        b = static_cast<uint8_t>(rng());
      }
    }
    std::vector<uint8_t> packed(nsq * kFastScanBbs / 2);
    PackFastScanRows([&](size_t k) { return rows[k].data(); }, kFastScanBbs, 0,
                     nsq, packed.data());
    std::vector<uint8_t> nibbles(packed.size(), 0);
    for (size_t v = 0; v < kFastScanBbs; ++v) {
      for (size_t sq = 0; sq < nsq; ++sq) {
        const uint8_t code = (rows[v][sq / 2] >> ((sq & 1) * 4)) & 15;
        SetPackedNibble(nibbles.data(), code, v, sq);
      }
    }
    EXPECT_EQ(nibbles, packed) << nsq;
  }
}

TEST(fast_scan_test, accumulate_sums_the_quantized_table) {
  std::mt19937 rng{5};
  std::normal_distribution<float> nd{0.f, 1.f};
  for (const size_t m : {1, 2, 5, 16, 31, 64}) {
    const size_t nsq = FastScanNsq(m);
    std::vector<float> table(m * kFastScanKsub);
    for (auto& t : table) {
      t = nd(rng);
    }
    FastScanLut lut;
    lut.Build(table.data(), m, kFastScanKsub);
    const uint8_t* q = lut.Packed();
    for (size_t sq = 0; sq < m; ++sq) {
      float lo = table[sq * kFastScanKsub];
      for (size_t j = 0; j < kFastScanKsub; ++j) {
        lo = std::min(lo, table[sq * kFastScanKsub + j]);
      }
      for (size_t j = 0; j < kFastScanKsub; ++j) {
        const float want = (table[sq * kFastScanKsub + j] - lo) / lut.Step(0);
        EXPECT_NEAR(q[sq * kFastScanKsub + j], want, 0.5f + 1e-3f);
      }
    }
    for (size_t sq = m; sq < nsq; ++sq) {
      for (size_t j = 0; j < kFastScanKsub; ++j) {
        EXPECT_EQ(q[sq * kFastScanKsub + j], 0);
      }
    }
    std::vector<uint8_t> codes(kFastScanBbs * nsq);
    for (auto& c : codes) {
      c = static_cast<uint8_t>(rng() & 15);
    }
    std::vector<uint8_t> packed(nsq * kFastScanBbs / 2, 0);
    for (size_t v = 0; v < kFastScanBbs; ++v) {
      for (size_t sq = 0; sq < nsq; ++sq) {
        SetPackedNibble(packed.data(), codes[v * nsq + sq], v, sq);
      }
    }
    uint16_t accu[kFastScanBbs];
    AccumulateFastScan(packed.data(), q, nsq, accu);
    for (size_t v = 0; v < kFastScanBbs; ++v) {
      uint32_t want = 0;
      double approx = 0;
      for (size_t sq = 0; sq < nsq; ++sq) {
        want += q[sq * kFastScanKsub + codes[v * nsq + sq]];
        if (sq < m) {
          approx += table[sq * kFastScanKsub + codes[v * nsq + sq]];
        }
      }
      EXPECT_EQ(accu[v], want) << "m=" << m << " v=" << v;
      EXPECT_NEAR(lut.Decode(accu[v]), approx, lut.Step(0) * (0.5 * m + 1));
    }
  }
}

}  // namespace
}  // namespace irs::quantizers
