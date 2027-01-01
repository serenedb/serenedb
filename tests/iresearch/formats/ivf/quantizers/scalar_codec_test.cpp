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
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <random>
#include <vector>

#include "iresearch/formats/ivf/quantizers/scalar_codec.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::VectorQuantization;
using irs::quantizers::ScalarCodec;

std::vector<float> Normal(size_t n, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> v(n);
  for (auto& x : v) {
    x = nd(rng);
  }
  return v;
}

bool Uniform(VectorQuantization q) {
  return q == VectorQuantization::USQ8 || q == VectorQuantization::USQ4;
}

bool Half(VectorQuantization q) {
  return q == VectorQuantization::FP16 || q == VectorQuantization::BF16;
}

ScalarCodec Trained(uint32_t d, VectorQuantization q) {
  ScalarCodec sq{d, q};
  if (Half(q)) {
    return sq;
  }
  if (Uniform(q)) {
    sq.trained = {-2.5f, 5.f};
    return sq;
  }
  sq.trained.resize(2 * d);
  for (uint32_t i = 0; i < d; ++i) {
    sq.trained[i] = -2.f - 0.01f * float(i);
    sq.trained[d + i] = 4.f + 0.02f * float(i);
  }
  return sq;
}

double Step(const ScalarCodec& sq, uint32_t i) {
  const bool byte =
    sq.quant == VectorQuantization::SQ8 || sq.quant == VectorQuantization::USQ8;
  const double vdiff = Uniform(sq.quant) ? sq.trained[1] : sq.trained[sq.d + i];
  return vdiff / (byte ? 255.0 : 15.0);
}

TEST(scalar_codec_test, round_trip_stays_within_one_step) {
  using enum VectorQuantization;
  for (const auto q : {SQ8, SQ4, USQ8, USQ4, FP16, BF16}) {
    for (const uint32_t d : {1U, 5U, 16U, 33U}) {
      const auto sq = Trained(d, q);
      EXPECT_EQ(sq.code_size,
                (q == SQ4 || q == USQ4) ? (d + 1) / 2 : (Half(q) ? 2 * d : d));
      const auto x = Normal(9 * d, d + uint32_t(q));
      std::vector<uint8_t> codes(9 * sq.code_size, 0xff);
      irs::quantizers::EncodeScalar(sq, x.data(), codes.data(), 9);
      std::vector<float> back(d);
      for (size_t v = 0; v < 9; ++v) {
        irs::quantizers::DecodeScalar(sq, codes.data() + v * sq.code_size,
                                      back.data());
        for (uint32_t i = 0; i < d; ++i) {
          const float xi = x[v * d + i];
          if (q == FP16) {
            EXPECT_EQ(back[i], float(static_cast<_Float16>(xi)));
          } else if (q == BF16) {
            EXPECT_NEAR(back[i], xi, std::abs(xi) / 128.f);
          } else {
            const double lo = Uniform(q) ? sq.trained[0] : sq.trained[i];
            const double hi =
              lo + (Uniform(q) ? sq.trained[1] : sq.trained[d + i]);
            const double clamped = std::clamp(double{xi}, lo, hi);
            EXPECT_NEAR(back[i], clamped, Step(sq, i) * 0.51 + 1e-6)
              << int(q) << " d=" << d;
          }
        }
      }
    }
  }
}

TEST(scalar_codec_test, out_of_range_and_nan_saturate) {
  using enum VectorQuantization;
  for (const auto q : {SQ8, SQ4, USQ8, USQ4}) {
    const auto sq = Trained(4, q);
    const float x[4] = {-1e9f, 1e9f, std::numeric_limits<float>::quiet_NaN(),
                        std::numeric_limits<float>::infinity()};
    std::vector<uint8_t> code(sq.code_size);
    irs::quantizers::EncodeScalar(sq, x, code.data(), 1);
    const uint8_t top = (q == SQ8 || q == USQ8) ? 255 : 15;
    const auto at = [&](size_t i) -> uint8_t {
      if (top == 255) {
        return code[i];
      }
      return (code[i / 2] >> ((i & 1) * 4)) & 15;
    };
    EXPECT_EQ(at(0), 0);
    EXPECT_EQ(at(1), top);
    EXPECT_EQ(at(2), 0);
    EXPECT_EQ(at(3), top);
  }
  ScalarCodec flat{2, VectorQuantization::SQ8};
  flat.trained = {1.f, 1.f, 0.f, 0.f};
  const float x[2] = {5.f, -5.f};
  uint8_t code[2] = {7, 7};
  irs::quantizers::EncodeScalar(flat, x, code, 1);
  EXPECT_EQ(code[0], 0);
  EXPECT_EQ(code[1], 0);
}

TEST(scalar_codec_test, bf16_rounds_half_up_in_the_bits) {
  ScalarCodec sq{4, VectorQuantization::BF16};
  const float x[4] = {std::bit_cast<float>(0x3F808000U),
                      std::bit_cast<float>(0x3F807FFFU),
                      std::bit_cast<float>(0xBF818000U), -0.f};
  uint8_t code[8];
  irs::quantizers::EncodeScalar(sq, x, code, 1);
  uint16_t h[4];
  std::memcpy(h, code, sizeof(h));
  EXPECT_EQ(h[0], 0x3F81);
  EXPECT_EQ(h[1], 0x3F80);
  EXPECT_EQ(h[2], 0xBF82);
  EXPECT_EQ(h[3], 0x8000);
}

double Reference(const ScalarCodec& sq, const float* q, const uint8_t* code,
                 bool l2, double& scale) {
  std::vector<float> x(sq.d);
  irs::quantizers::DecodeScalar(sq, code, x.data());
  double s = 0;
  scale = 1;
  for (uint32_t i = 0; i < sq.d; ++i) {
    if (l2) {
      s += (double{q[i]} - x[i]) * (double{q[i]} - x[i]);
      scale += (double{q[i]} - x[i]) * (double{q[i]} - x[i]);
    } else {
      s += double{q[i]} * x[i];
      scale += std::abs(double{q[i]} * x[i]);
    }
  }
  return s;
}

std::vector<float> Score(const irs::quantizers::ScalarWeights& w,
                         const irs::quantizers::ScalarRows& rows, size_t n) {
  std::vector<float> out(n);
  const auto* weights = &w;
  irs::quantizers::ScoreScalar({&weights, 1}, rows, n, out.data(), n);
  return out;
}

TEST(scalar_codec_test, distances_match_the_decoded_vectors) {
  using enum VectorQuantization;
  for (const auto kind : {SQ4, USQ4, FP16, BF16}) {
    for (const uint32_t d : {5U, 8U, 13U, 16U, 24U, 32U, 100U, 128U}) {
      const auto sq = Trained(d, kind);
      const size_t n = 7;
      const auto x = Normal(n * d, d * 3 + uint32_t(kind));
      std::vector<uint8_t> codes(n * sq.code_size);
      irs::quantizers::EncodeScalar(sq, x.data(), codes.data(), n);
      std::vector<uint32_t> swapped(n);
      for (size_t i = 0; i < n; ++i) {
        swapped[i] = uint32_t(i + 1 < n ? i ^ 1 : i);
      }
      for (const bool l2 : {true, false}) {
        irs::quantizers::ScalarWeights w;
        for (const uint32_t seed : {1U, 2U}) {
          const auto q = Normal(d, seed + d);
          irs::quantizers::TrainScalar(sq, q.data(), l2, false, w);
          const auto out =
            Score(w, {.base = codes.data(), .stride = sq.code_size}, n);
          const auto gathered = Score(w,
                                      {.base = codes.data(),
                                       .stride = sq.code_size,
                                       .ids = swapped.data()},
                                      n);
          for (size_t i = 0; i < n; ++i) {
            double scale = 0;
            const double ref = Reference(
              sq, q.data(), codes.data() + i * sq.code_size, l2, scale);
            const double want = l2 ? -ref : ref;
            EXPECT_NEAR(out[i], want, 1e-5 * scale)
              << int(kind) << " d=" << d << " l2=" << l2 << " i=" << i;
            EXPECT_EQ(gathered[i], out[swapped[i]])
              << int(kind) << " d=" << d << " l2=" << l2 << " i=" << i;
          }
        }
      }
    }
  }
}

TEST(scalar_codec_test, a_zero_range_scores_its_constant) {
  using enum VectorQuantization;
  for (const auto kind : {USQ4, SQ4}) {
    for (const uint32_t d : {5U, 8U, 16U, 128U}) {
      ScalarCodec sq{d, kind};
      sq.trained.assign(Uniform(kind) ? 2 : 2 * size_t{d}, 0.f);
      std::fill_n(sq.trained.begin(), Uniform(kind) ? 1 : d, 1.5f);
      const auto x = Normal(2 * d, d);
      std::vector<uint8_t> codes(2 * sq.code_size);
      irs::quantizers::EncodeScalar(sq, x.data(), codes.data(), 2);
      const auto q = Normal(d, d + 1);
      for (const bool l2 : {true, false}) {
        double want = 0;
        for (const float v : q) {
          want += l2 ? -(double{v} - 1.5) * (double{v} - 1.5) : 1.5 * v;
        }
        irs::quantizers::ScalarWeights w;
        irs::quantizers::TrainScalar(sq, q.data(), l2, false, w);
        for (const float v :
             Score(w, {.base = codes.data(), .stride = sq.code_size}, 2)) {
          EXPECT_NEAR(v, want, 1e-4 * (1 + std::abs(want)))
            << int(kind) << " d=" << d << " l2=" << l2;
        }
      }
    }
  }
}

TEST(scalar_codec_test, sq8_weights_score_like_the_decoded_vectors) {
  using enum VectorQuantization;
  for (const auto kind : {SQ8, USQ8}) {
    for (const uint32_t d : {16U, 33U, 64U, 100U, 128U, 200U}) {
      const auto sq = Trained(d, kind);
      const size_t n = 9;
      const auto x = Normal(n * d, d + uint32_t(kind));
      std::vector<uint8_t> codes(n * d);
      irs::quantizers::EncodeScalar(sq, x.data(), codes.data(), n);
      for (const bool l2 : {true, false}) {
        for (const bool integer : {false, true}) {
          const auto q = Normal(d, 7 * d);
          irs::quantizers::ScalarWeights w;
          irs::quantizers::TrainScalar(sq, q.data(), l2, integer, w);
          EXPECT_EQ(irs::quantizers::IntIp(w), integer && !l2);
          const auto out = Score(w, {.base = codes.data(), .stride = d}, n);
          for (size_t i = 0; i < n; ++i) {
            double scale = 0;
            const double ref =
              Reference(sq, q.data(), codes.data() + i * d, l2, scale);
            const double want = l2 ? -ref : ref;
            const double tol =
              (irs::quantizers::IntIp(w) ? 1e-2 : 1e-4) * scale;
            EXPECT_NEAR(out[i], want, tol)
              << int(kind) << " d=" << d << " l2=" << l2 << " int=" << integer;
          }
        }
      }
    }
  }
  const auto sq = Trained(32, USQ8);
  const std::vector<float> flat(32, 0.5f);
  irs::quantizers::ScalarWeights w;
  irs::quantizers::TrainScalar(sq, flat.data(), false, true, w);
  EXPECT_FALSE(irs::quantizers::IntIp(w));
}

}  // namespace
