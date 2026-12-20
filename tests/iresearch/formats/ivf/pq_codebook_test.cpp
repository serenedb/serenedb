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
#include <iresearch/formats/ivf/quantizers/pq_codebook.hpp>
#include <limits>
#include <random>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::quantizers::PqCodebook;

std::vector<float> Clustered(size_t n, size_t d, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> centers(12 * d);
  for (auto& x : centers) {
    x = 3.f * nd(rng);
  }
  std::vector<float> v(n * d);
  for (size_t i = 0; i < n; ++i) {
    const size_t c = rng() % 12;
    for (size_t j = 0; j < d; ++j) {
      v[i * d + j] = centers[c * d + j] + nd(rng);
    }
  }
  return v;
}

uint32_t Code(const PqCodebook& pq, const uint8_t* code, uint32_t m) {
  if (pq.nbits == 8) {
    return code[m];
  }
  return (code[m / 2] >> ((m & 1) * 4)) & 15;
}

double SubDist(const float* x, const float* c, size_t dsub) {
  double s = 0;
  for (size_t i = 0; i < dsub; ++i) {
    s += (double{x[i]} - c[i]) * (double{x[i]} - c[i]);
  }
  return s;
}

void CheckCodebook(uint32_t d, uint32_t m, uint32_t nbits) {
  const size_t n = nbits == 8 ? 3000 : 1500;
  const auto x = Clustered(n, d, d * 31 + m + nbits);
  PqCodebook pq{d, m, nbits};
  ASSERT_EQ(pq.dsub, d / m);
  ASSERT_EQ(pq.ksub, 1U << nbits);
  ASSERT_EQ(pq.code_size, (m * nbits + 7) / 8);
  irs::quantizers::TrainPq(pq, x.data(), n, 10);
  ASSERT_EQ(pq.centroids.size(), size_t{m} * pq.ksub * pq.dsub);
  for (const float v : pq.centroids) {
    ASSERT_TRUE(std::isfinite(v));
  }
  std::vector<uint8_t> codes(n * pq.code_size);
  irs::quantizers::ComputePqCodes(pq, x.data(), codes.data(), n);
  const std::vector<float> zero(pq.dsub);
  std::vector<float> decoded(d);
  for (size_t i = 0; i < n; i += 7) {
    const float* xi = x.data() + i * d;
    const uint8_t* code = codes.data() + i * pq.code_size;
    irs::quantizers::DecodePq(pq, code, decoded.data());
    for (uint32_t s = 0; s < m; ++s) {
      const float* sub = xi + s * pq.dsub;
      const float* table = pq.centroids.data() + size_t{s} * pq.ksub * pq.dsub;
      double best = std::numeric_limits<double>::max();
      double scale = 1 + SubDist(sub, zero.data(), pq.dsub);
      for (uint32_t c = 0; c < pq.ksub; ++c) {
        best = std::min(best, SubDist(sub, table + c * pq.dsub, pq.dsub));
        scale =
          std::max(scale, SubDist(table + c * pq.dsub, zero.data(), pq.dsub));
      }
      const uint32_t c = Code(pq, code, s);
      ASSERT_LT(c, pq.ksub);
      const double got = SubDist(sub, table + c * pq.dsub, pq.dsub);
      ASSERT_NEAR(got, best, 1e-4 * scale)
        << "d=" << d << " m=" << m << " nbits=" << nbits << " i=" << i;
      for (uint32_t t = 0; t < pq.dsub; ++t) {
        ASSERT_EQ(decoded[s * pq.dsub + t], table[c * pq.dsub + t]);
      }
    }
  }
  const auto q = Clustered(1, d, 777);
  std::vector<float> ip(size_t{m} * pq.ksub);
  irs::quantizers::PqInnerProducts(pq, q.data(), ip.data());
  for (uint32_t s = 0; s < m; ++s) {
    for (uint32_t c = 0; c < pq.ksub; ++c) {
      const float* cent =
        pq.centroids.data() + (size_t{s} * pq.ksub + c) * pq.dsub;
      double want = 0;
      double scale = 1;
      for (uint32_t t = 0; t < pq.dsub; ++t) {
        want += double{q[s * pq.dsub + t]} * cent[t];
        scale += std::abs(double{q[s * pq.dsub + t]} * cent[t]);
      }
      ASSERT_NEAR(ip[s * pq.ksub + c], want, 1e-5 * scale)
        << "d=" << d << " m=" << m << " nbits=" << nbits;
    }
  }
  PqCodebook copy{d, m, nbits};
  copy.centroids = pq.centroids;
  irs::quantizers::TransposePqCentroids(copy);
  EXPECT_EQ(copy.transposed, pq.transposed);
  std::vector<uint8_t> again(n * pq.code_size);
  irs::quantizers::ComputePqCodes(copy, x.data(), again.data(), n);
  EXPECT_EQ(again, codes);
}

TEST(pq_codebook_test, codes_pick_the_nearest_centroid_for_every_subspace) {
  for (const auto [d, m] : {std::pair{16U, 16U},
                            {16U, 8U},
                            {24U, 8U},
                            {32U, 8U},
                            {64U, 8U},
                            {48U, 4U},
                            {64U, 4U},
                            {96U, 3U},
                            {128U, 4U},
                            {64U, 2U}}) {
    ASSERT_NO_FATAL_FAILURE(CheckCodebook(d, m, 4));
    ASSERT_NO_FATAL_FAILURE(CheckCodebook(d, m, 8));
  }
}

TEST(pq_codebook_test, a_batch_over_the_encode_block_codes_like_single_rows) {
  constexpr uint32_t d = 2;
  constexpr size_t n = size_t{256} * 1024 + 3;
  const auto x = Clustered(n, d, 5);
  PqCodebook pq{d, 1, 4};
  irs::quantizers::TrainPq(pq, x.data(), 2000, 10);
  std::vector<uint8_t> codes(n * pq.code_size);
  irs::quantizers::ComputePqCodes(pq, x.data(), codes.data(), n);
  std::vector<uint8_t> single(pq.code_size);
  for (size_t i = 0; i < n; ++i) {
    irs::quantizers::ComputePqCodes(pq, x.data() + i * d, single.data(), 1);
    ASSERT_EQ(codes[i], single[0]) << "i=" << i;
  }
}

}  // namespace
