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
#include <bit>
#include <cmath>
#include <functional>
#include <limits>
#include <span>

#include "iresearch/formats/ivf/quantizers/common.hpp"
#include "iresearch/formats/vector_distance.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/vector_kernels.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wpsabi"

namespace irs::quantizers {
namespace {

struct [[gnu::packed]] SignBitFactors {
  float or_minus_c_l2sqr = 0;
  float dp_multiplier = 0;
};

struct [[gnu::packed]] SignBitFactorsWithError : SignBitFactors {
  float f_error = 0;
};

struct [[gnu::packed]] ExtraBitsFactors {
  float f_add_ex = 0;
  float f_rescale_ex = 0;
};

static_assert(sizeof(SignBitFactors) == 8);
static_assert(sizeof(SignBitFactorsWithError) == 12);
static_assert(sizeof(ExtraBitsFactors) == 8);

struct QueryFactors {
  float c1 = 0;
  float c2 = 0;
  float c34 = 0;
  float qr_to_c_l2sqr = 0;
  float qr_norm_l2sqr = 0;
  float q_dot_c = 0;
  float g_error = 0;
};

constexpr uint8_t kRaBitQMaxCode = 255;

size_t PerVectorStorage(size_t nb_bits, size_t d) noexcept {
  const size_t ex_bits = nb_bits - 1;
  if (ex_bits == 0) {
    return sizeof(SignBitFactors);
  }
  return sizeof(SignBitFactorsWithError) + sizeof(ExtraBitsFactors) +
         (d * ex_bits + 7) / 8;
}

SignBitFactorsWithError VectorFactors(const float* x, size_t d,
                                      const float* centroid, bool l2,
                                      bool compute_error) {
  float norm_l2sqr = 0.0f;
  float or_l2sqr = 0.0f;
  float dp_oo = 0.0f;
  for (size_t j = 0; j < d; j++) {
    const float x_val = x[j];
    const float or_minus_c = x_val - centroid[j];
    const float or_minus_c_sq = or_minus_c * or_minus_c;
    norm_l2sqr += or_minus_c_sq;
    or_l2sqr += x_val * x_val;
    const bool xb = or_minus_c > 0.0f;
    dp_oo += xb ? or_minus_c : -or_minus_c;
  }
  constexpr float kEpsilon = std::numeric_limits<float>::epsilon();
  constexpr float kConstEpsilon = 1.9f;
  SDB_ASSERT(d > 1);
  const float inv_d_sqrt = 1.0f / std::sqrt(static_cast<float>(d));
  const float sqrt_norm_l2 = std::sqrt(norm_l2sqr);
  const float inv_norm_l2 = norm_l2sqr < kEpsilon ? 1.0f : 1.0f / sqrt_norm_l2;
  const float normalized_dp = dp_oo * inv_norm_l2 * inv_d_sqrt;
  const float inv_dp_oo =
    std::abs(normalized_dp) < kEpsilon ? 1.0f : 1.0f / normalized_dp;
  SignBitFactorsWithError factors;
  factors.or_minus_c_l2sqr = l2 ? norm_l2sqr : norm_l2sqr - or_l2sqr;
  factors.dp_multiplier = inv_dp_oo * sqrt_norm_l2;
  if (compute_error) {
    const float xu_cb_norm_sqr = static_cast<float>(d) * 0.25f;
    const float ip_resi_xucb = 0.5f * dp_oo;
    float tmp_error = 0.0f;
    if (std::abs(ip_resi_xucb) > kEpsilon) {
      const float ratio_sq =
        (norm_l2sqr * xu_cb_norm_sqr) / (ip_resi_xucb * ip_resi_xucb);
      if (ratio_sq > 1.0f) {
        tmp_error = sqrt_norm_l2 * kConstEpsilon *
                    std::sqrt((ratio_sq - 1.0f) / static_cast<float>(d - 1));
      }
    }
    factors.f_error = l2 ? 2.0f * tmp_error : 1.0f * tmp_error;
  }
  return factors;
}

constexpr float kTightStart[9] = {0.0f,  0.15f, 0.20f, 0.52f, 0.59f,
                                  0.71f, 0.75f, 0.77f, 0.81f};

constexpr double kExEps = 1e-5;

float OptimalScaling(const float* o_abs, size_t d, size_t nb_bits) {
  const size_t ex_bits = nb_bits - 1;
  constexpr int kNEnum = 10;
  const int max_code = (1 << ex_bits) - 1;
  const float max_o = *absl::c_max_element(std::span{o_abs, d});
  const float t_end = static_cast<float>(max_code + kNEnum) / max_o;
  const float t_start = t_end * kTightStart[ex_bits];
  TrackedVector<int> cur_o_bar(d);
  float sqr_denominator = static_cast<float>(d) * 0.25f;
  float numerator = 0.0f;
  size_t most_steps = 0;
  for (size_t i = 0; i < d; ++i) {
    const int cur = static_cast<int>((t_start * o_abs[i]) + kExEps);
    const int last = std::min(static_cast<int>(t_end * o_abs[i]) + 1, max_code);
    most_steps += static_cast<size_t>(std::max(last - cur, 1));
    cur_o_bar[i] = cur;
    sqr_denominator += static_cast<float>(cur * cur + cur);
    numerator += (cur + 0.5f) * o_abs[i];
  }
  float inv_sqrt_denom = 1.0f / std::sqrt(sqr_denominator);
  TrackedVector<uint64_t> steps;
  steps.reserve(most_steps);
  for (size_t i = 0; i < d; ++i) {
    const float inv_o_abs = 1.0f / o_abs[i];
    int code = cur_o_bar[i];
    do {
      const float t = static_cast<float>(++code) * inv_o_abs;
      if (!(t < t_end)) {
        break;
      }
      steps.push_back(uint64_t{std::bit_cast<uint32_t>(t)} << 32 | i);
    } while (code < max_code);
  }
  ordering::RadixSortInPlace(std::span{steps},
                             ordering::OneWord{std::identity{}});
  float max_ip = 0.0f;
  float t = 0.0f;
  for (const uint64_t step : steps) {
    const auto dim = static_cast<uint32_t>(step);
    const float delta = 2.0f * ++cur_o_bar[dim];
    sqr_denominator += delta;
    numerator += o_abs[dim];
    const float old_denom = sqr_denominator - delta;
    inv_sqrt_denom =
      inv_sqrt_denom * (1.0f - 0.5f * delta / (old_denom + delta * 0.5f));
    const float cur_ip = numerator * inv_sqrt_denom;
    if (cur_ip > max_ip) {
      max_ip = cur_ip;
      t = std::bit_cast<float>(static_cast<uint32_t>(step >> 32));
    }
  }
  return t;
}

void QuantizeExBits(const float* residual, size_t d, size_t nb_bits,
                    uint8_t* ex_code, ExtraBitsFactors& ex_factors, bool l2,
                    const float* centroid) {
  const size_t ex_bits = nb_bits - 1;
  const float norm_sqr = NormL2Sqr(residual, d);
  const float norm = std::sqrt(norm_sqr);
  if (norm < 1e-10f) {
    std::memset(ex_code, 0, (d * ex_bits + 7) / 8);
    ex_factors.f_add_ex = 0.0f;
    ex_factors.f_rescale_ex = 0.0f;
    return;
  }
  TrackedVector<float> o_abs(d);
  for (size_t i = 0; i < d; i++) {
    const float normalized = residual[i] / norm;
    o_abs[i] = std::abs(normalized);
  }
  const float t = OptimalScaling(o_abs.data(), d, nb_bits);
  TrackedVector<int> tmp_code(d);
  double ipnorm = 0;
  const int max_code = (1 << ex_bits) - 1;
  for (size_t i = 0; i < d; i++) {
    tmp_code[i] = std::min(static_cast<int>(t * o_abs[i] + kExEps), max_code);
    ipnorm += (tmp_code[i] + 0.5) * o_abs[i];
  }
  for (size_t i = 0; i < d; i++) {
    if (residual[i] <= 0) {
      tmp_code[i] = (~tmp_code[i]) & max_code;
    }
  }
  std::memset(ex_code, 0, (d * ex_bits + 7) / 8);
  size_t bit_pos = 0;
  for (size_t i = 0; i < d; i++) {
    for (size_t bit = 0; bit < ex_bits; bit++) {
      if ((tmp_code[i] & (1 << bit)) != 0) {
        ex_code[bit_pos / 8] =
          static_cast<uint8_t>(ex_code[bit_pos / 8] | (1 << (bit_pos % 8)));
      }
      bit_pos++;
    }
  }
  const auto ipnorm_inv = static_cast<float>(1.0 / ipnorm);
  if (l2) {
    ex_factors.f_add_ex = norm * norm;
    ex_factors.f_rescale_ex = ipnorm_inv * -2.0f * norm;
  } else {
    ex_factors.f_add_ex = InnerProduct(residual, centroid, d);
    ex_factors.f_rescale_ex = ipnorm_inv * norm;
  }
}

uint8_t RoundClampedByte(float x, uint8_t max_code) noexcept {
  if (!(x > 0.0f)) {
    return 0;
  }
  if (x >= max_code) {
    return max_code;
  }
  return static_cast<uint8_t>(static_cast<int>(x + 0.5f));
}

template<size_t W>
IRS_FORCE_INLINE size_t QuantizeQueryLanes(const float* rq, size_t d,
                                           float v_min, float inv_delta,
                                           uint8_t* qq, size_t& sum) noexcept {
  using F = simd::Vec<float, W>;
  using I = simd::Vec<int32_t, W>;
  const F shift = F{} + v_min * inv_delta;
  const F scale = F{} + inv_delta;
  size_t i = 0;
  for (; i + W <= d; i += W) {
    F scaled = __builtin_elementwise_fma(simd::Load<F>(rq + i), scale, -shift);
    scaled = scaled > 0.f ? scaled : F{};
    scaled = scaled < 255.f ? scaled : F{} + 255.f;
    const I rounded = __builtin_convertvector(scaled + 0.5f, I);
    for (size_t k = 0; k < W; ++k) {
      qq[i + k] = static_cast<uint8_t>(rounded[k]);
      sum += static_cast<size_t>(rounded[k]);
    }
  }
  return i;
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 size_t QuantizeQuery512(const float* rq, size_t d,
                                          float v_min, float inv_delta,
                                          uint8_t* qq, size_t& sum) noexcept {
  return QuantizeQueryLanes<16>(rq, d, v_min, inv_delta, qq, sum);
}
#endif

size_t QuantizeQuery(const float* rq, size_t d, float v_min, float inv_delta,
                     uint8_t* qq, size_t& sum) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return QuantizeQuery512(rq, d, v_min, inv_delta, qq, sum);
  }
#endif
  return QuantizeQueryLanes<8>(rq, d, v_min, inv_delta, qq, sum);
}

QueryFactors ComputeQueryFactors(const float* rq, size_t d, bool l2,
                                 TrackedVector<uint8_t>& qq) {
  QueryFactors qf;
  qf.qr_to_c_l2sqr = NormL2Sqr(rq, d);
  qf.g_error = std::sqrt(qf.qr_to_c_l2sqr);
  const float inv_d_sqrt = 1.0f / std::sqrt(static_cast<float>(d));
  float v_min = rq[0];
  float v_max = rq[0];
  for (size_t i = 1; i < d; i++) {
    v_min = std::min(v_min, rq[i]);
    v_max = std::max(v_max, rq[i]);
  }
  const float delta = (v_max - v_min) / kRaBitQMaxCode;
  qq.resize(d);
  size_t sum_qq = 0;
  if (delta <= 0.0f) {
    std::memset(qq.data(), 0, d);
  } else {
    const float inv_delta = 1.0f / delta;
    size_t i = QuantizeQuery(rq, d, v_min, inv_delta, qq.data(), sum_qq);
    for (; i < d; i++) {
      const uint8_t v =
        RoundClampedByte((rq[i] - v_min) * inv_delta, kRaBitQMaxCode);
      qq[i] = v;
      sum_qq += v;
    }
  }
  qf.c1 = 2 * delta * inv_d_sqrt;
  qf.c2 = 2 * v_min * inv_d_sqrt;
  qf.c34 = inv_d_sqrt * (delta * sum_qq + d * v_min);
  if (!l2) {
    qf.qr_norm_l2sqr = qf.qr_to_c_l2sqr;
  }
  return qf;
}

float Adjusted1Bit(float normalized, const SignBitFactors& fac,
                   const QueryFactors& qf) noexcept {
  const float final_dot = normalized - qf.c34;
  float adjusted =
    fac.or_minus_c_l2sqr + qf.qr_to_c_l2sqr - 2 * fac.dp_multiplier * final_dot;
  if (qf.qr_norm_l2sqr != 0.0f) {
    adjusted = -0.5f * (adjusted - qf.qr_norm_l2sqr);
  } else {
    adjusted = std::max(0.0f, adjusted);
  }
  return adjusted;
}

bool ShouldRefine(float est, float f_error, float g_error, float threshold,
                  bool similarity) noexcept {
  const float error_adjustment = f_error * g_error;
  if (similarity) {
    const float upper = est + error_adjustment;
    return upper > threshold;
  }
  const float lower = std::max(0.0f, est - error_adjustment);
  return lower < threshold;
}

float IpScalar(const uint8_t* sign_bits, const uint8_t* ex_code,
               const float* rq, size_t start, size_t d, size_t ex_bits,
               float cb) noexcept {
  float result = 0.0f;
  if (ex_bits == 8) {
    for (size_t i = start; i < d; ++i) {
      const int sb = (sign_bits[i / 8] >> (i % 8)) & 1;
      result += rq[i] * (static_cast<float>((sb << 8) + ex_code[i]) + cb);
    }
    return result;
  }
  const uint32_t code_mask = (1U << ex_bits) - 1;
  for (size_t i = start; i < d; i++) {
    const int sb = (sign_bits[i / 8] >> (i % 8)) & 1;
    const size_t bit_pos = i * ex_bits;
    const size_t byte_idx = bit_pos / 8;
    const size_t bit_offset = bit_pos % 8;
    uint32_t raw = ex_code[byte_idx];
    if (bit_offset + ex_bits > 8) {
      raw |= uint32_t{ex_code[byte_idx + 1]} << 8;
    }
    const auto ex_val = static_cast<int>((raw >> bit_offset) & code_mask);
    result += rq[i] * (static_cast<float>((sb << ex_bits) + ex_val) + cb);
  }
  return result;
}

template<size_t W>
IRS_FORCE_INLINE simd::Vec<int32_t, W> BitsOf(const uint8_t* bits,
                                              int32_t value) noexcept {
  using I = simd::Vec<int32_t, W>;
  using Word = std::conditional_t<W == 8, uint8_t, uint16_t>;
  const I bit = (I{} + 1) << simd::Iota<I>();
  Word word;
  std::memcpy(&word, bits, sizeof(word));
  return (((I{} + word) & bit) != 0) & value;
}

template<size_t W>
IRS_FORCE_INLINE simd::Vec<float, W> Reconstruct(const uint8_t* sign_bits,
                                                 const uint8_t* ex_code,
                                                 size_t i, size_t ex_bits,
                                                 float cb) noexcept {
  using I = simd::Vec<int32_t, W>;
  I codes;
  if (ex_bits == 8) {
    codes = __builtin_convertvector(
      simd::Load<simd::Vec<uint8_t, W>>(ex_code + i), I);
  } else if (ex_bits == 1) {
    codes = BitsOf<W>(ex_code + i / 8, 1);
  } else {
    using U64 = simd::Vec<uint64_t, 8>;
    using I8 = simd::Vec<int32_t, 8>;
    const U64 shift = simd::Iota<U64>() * ex_bits;
    const U64 mask = U64{} + ((uint64_t{1} << ex_bits) - 1);
    I8 parts[W / 8];
    for (size_t g = 0; g < W / 8; ++g) {
      uint64_t word;
      std::memcpy(&word, ex_code + (i / 8 + g) * ex_bits, sizeof(word));
      parts[g] = __builtin_convertvector(((U64{} + word) >> shift) & mask, I8);
    }
    if constexpr (W == 8) {
      codes = parts[0];
    } else {
      codes = simd::Join(parts[0], parts[1]);
    }
  }
  const I signs = BitsOf<W>(sign_bits + i / 8, int32_t{1} << ex_bits);
  return __builtin_convertvector(codes + signs, simd::Vec<float, W>) + cb;
}

template<size_t W>
IRS_FORCE_INLINE simd::Vec<float, W> Low8(simd::Vec<float, 8> v) noexcept {
  if constexpr (W == 8) {
    return v;
  } else {
    return simd::Join(v, simd::Vec<float, 8>{});
  }
}

#if defined(__x86_64__)
IRS_FORCE_INLINE float MultibitIpWide(const uint8_t* sign_bits,
                                      const uint8_t* ex_code, const float* rq,
                                      size_t d, size_t ex_bits,
                                      float cb) noexcept {
  using F = simd::Vec<float, 16>;
  F acc{};
  size_t i = 0;
  for (; i + 16 <= d; i += 16) {
    acc = __builtin_elementwise_fma(
      simd::Load<F>(rq + i),
      Reconstruct<16>(sign_bits, ex_code, i, ex_bits, cb), acc);
  }
  if (ex_bits >= 2 && ex_bits <= 7 && i + 8 <= d) {
    acc = __builtin_elementwise_fma(
      Low8<16>(simd::Load<simd::Vec<float, 8>>(rq + i)),
      Low8<16>(Reconstruct<8>(sign_bits, ex_code, i, ex_bits, cb)), acc);
    i += 8;
  }
  float result = simd::ReduceAdd(acc);
  result += IpScalar(sign_bits, ex_code, rq, i, d, ex_bits, cb);
  return result;
}

IRS_TARGET_AVX512 float MultibitIp512(const uint8_t* sign_bits,
                                      const uint8_t* ex_code, const float* rq,
                                      size_t d, size_t ex_bits,
                                      float cb) noexcept {
  return MultibitIpWide(sign_bits, ex_code, rq, d, ex_bits, cb);
}
#endif

float MultibitIp(const uint8_t* sign_bits, const uint8_t* ex_code,
                 const float* rq, size_t d, size_t ex_bits, float cb) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    return MultibitIp512(sign_bits, ex_code, rq, d, ex_bits, cb);
  }
#endif
  using F = simd::Vec<float, 8>;
  if (ex_bits == 8) {
    F acc0{};
    F acc1{};
    size_t i = 0;
    const auto step = [&](F& acc, size_t at) IRS_FORCE_INLINE {
      acc = __builtin_elementwise_fma(
        simd::Load<F>(rq + at),
        Reconstruct<8>(sign_bits, ex_code, at, ex_bits, cb), acc);
    };
    for (; i + 32 <= d; i += 32) {
      step(acc0, i);
      step(acc1, i + 8);
      step(acc0, i + 16);
      step(acc1, i + 24);
    }
    for (; i + 8 <= d; i += 8) {
      step(acc0, i);
    }
    return simd::ReduceAddPairs(acc0 + acc1) +
           IpScalar(sign_bits, ex_code, rq, i, d, ex_bits, cb);
  }
  F acc{};
  size_t i = 0;
  for (; i + 8 <= d; i += 8) {
    acc = __builtin_elementwise_fma(
      simd::Load<F>(rq + i), Reconstruct<8>(sign_bits, ex_code, i, ex_bits, cb),
      acc);
  }
  float result = simd::ReduceAddPairs(acc);
  result += IpScalar(sign_bits, ex_code, rq, i, d, ex_bits, cb);
  return result;
}

float FullMultibitDistance(const uint8_t* sign_bits, const uint8_t* ex_code,
                           const ExtraBitsFactors& ex_fac, const float* rq,
                           float qr_base, size_t d, size_t ex_bits,
                           bool l2) noexcept {
  const float cb = -(static_cast<float>(1 << ex_bits) - 0.5f);
  const float ex_ip = MultibitIp(sign_bits, ex_code, rq, d, ex_bits, cb);
  float dist = qr_base + ex_fac.f_add_ex + ex_fac.f_rescale_ex * ex_ip;
  if (l2) {
    dist = std::max(0.0f, dist);
  }
  return dist;
}

void UnpackSignBits(const uint8_t* block, size_t nsq, size_t offset,
                    uint8_t* out) noexcept {
  const bool nibble_high = offset > 15;
  const size_t vid = offset & 15;
  const size_t in_group = vid < 8 ? vid << 1 : ((vid - 8) << 1) + 1;
  SDB_ASSERT(nsq % 2 == 0);
  for (size_t k = 0; k < nsq / 2; k++) {
    const size_t base = k * kFastScanBbs;
    const uint8_t raw_even = block[base + in_group];
    const uint8_t raw_odd = block[base + in_group + 16];
    const uint8_t nib0 = nibble_high ? (raw_even >> 4) : (raw_even & 0xF);
    const uint8_t nib1 = nibble_high ? (raw_odd >> 4) : (raw_odd & 0xF);
    out[k] = static_cast<uint8_t>(nib0 | (nib1 << 4));
  }
}

constexpr size_t SignBytes(uint32_t rotated_d) noexcept {
  return (static_cast<size_t>(rotated_d) + 7) / 8;
}

TrackedVector<byte_type> PackSigns(std::span<const float> signs) {
  TrackedVector<byte_type> out(SignBytes(static_cast<uint32_t>(signs.size())),
                               0);
  for (size_t i = 0; i < signs.size(); ++i) {
    if (signs[i] > 0.f) {
      out[i / 8] = static_cast<byte_type>(out[i / 8] | (1U << (i % 8)));
    }
  }
  return out;
}

void LoadSigns(std::span<const byte_type> stats, size_t offset, uint32_t rd,
               TrackedVector<float>& signs) {
  SDB_ASSERT(stats.size() >= offset + SignBytes(rd));
  const byte_type* p = stats.data() + offset;
  signs.resize(rd);
  for (uint32_t i = 0; i < rd; ++i) {
    signs[i] = ((p[i / 8] >> (i % 8)) & 1U) != 0 ? 1.f : -1.f;
  }
}

struct RaBitQStatsHeader {
  uint32_t nb_bits;
  uint32_t d;
};

struct RaBitQLayout {
  uint32_t d = 0;
  uint32_t rd = 0;
  uint32_t nb_bits = 0;
  uint32_t ex_bits = 0;
  uint32_t m = 0;
  uint32_t nsq = 0;
  uint32_t row_code_bytes = 0;
  uint32_t group_code_bytes = 0;
  uint32_t storage = 0;
  uint32_t ex_code_size = 0;
  uint32_t record_size = 0;
  bool row_major = false;

  uint32_t RowAuxOffset() const noexcept { return row_code_bytes; }
  uint32_t RowCsOffset() const noexcept { return row_code_bytes + storage; }
  uint32_t RowNormOffset() const noexcept {
    return RowCsOffset() + static_cast<uint32_t>(sizeof(float));
  }

  uint32_t AuxOffset() const noexcept { return group_code_bytes; }
  uint32_t CsOffset() const noexcept {
    return AuxOffset() + static_cast<uint32_t>(kFastScanBbs) * storage;
  }
  uint32_t GroupBytes() const noexcept {
    return static_cast<uint32_t>(kFastScanBbs) * record_size;
  }
  PayloadBlockSetting BlockSetting() const noexcept {
    return {
      .group_size = row_major ? 1U : uint32_t{kFastScanBbs},
      .record_size = record_size,
      .alignment = row_major ? 1U : uint32_t{alignof(float)},
    };
  }
};

RaBitQLayout MakeRaBitQLayout(uint32_t d, uint32_t nb_bits,
                              bool row_major) noexcept {
  RaBitQLayout l;
  l.d = d;
  l.rd = RotatedDim(d);
  l.nb_bits = nb_bits;
  l.ex_bits = nb_bits - 1;
  l.m = l.rd / static_cast<uint32_t>(kFastScanBits);
  l.nsq = static_cast<uint32_t>(FastScanNsq(l.m));
  l.row_code_bytes = (l.m + 1) / 2;
  l.group_code_bytes = static_cast<uint32_t>(kFastScanBbs) * l.nsq / 2;
  l.storage = static_cast<uint32_t>(PerVectorStorage(nb_bits, l.rd));
  l.ex_code_size = (l.rd * l.ex_bits + 7) / 8;
  l.row_major = row_major;
  l.record_size = (row_major ? l.row_code_bytes : l.nsq / 2) + l.storage +
                  static_cast<uint32_t>(sizeof(float)) * (row_major ? 2U : 1U);
  return l;
}

template<VectorMetric M>
class RaBitQuantizerWriter final : public QuantizerWriter {
 public:
  RaBitQuantizerWriter(uint32_t d, uint32_t nb_bits, bool row_major)
    : _lay{MakeRaBitQLayout(d, nb_bits, row_major)},
      _inv_rd_sqrt{1.f / std::sqrt(static_cast<float>(_lay.rd))} {
    GenerateSigns(_lay.rd, kIvfRotationSeed, _signs);
    _rotated.resize(_lay.rd);
    _residual.resize(_lay.rd);
    if (_lay.row_major) {
      _row.resize(_lay.record_size);
    } else {
      _packed.resize(_lay.group_code_bytes);
      _aux.resize(kFastScanBbs * size_t{_lay.storage});
    }
    SDB_ASSERT(_lay.rd % kFastScanBits == 0);
  }

  void Train(const float* /*vecs*/, size_t /*n*/) final {}

  void SetClusterCentroid(const float* centroid) final {
    _centroid.resize(_lay.rd);
    RotateInto(_signs.data(), centroid, _centroid.data(), _lay.d, _lay.rd);
    _centroid_sum = 0.f;
    for (uint32_t j = 0; j < _lay.rd; ++j) {
      _centroid_sum += _centroid[j];
    }
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return _lay.BlockSetting();
  }

  void Encode(duckdb::WriteStream& out, const float* vecs, size_t n) final {
    SDB_ASSERT(_centroid.size() == _lay.rd);
    for (size_t i = 0; i < n; ++i) {
      const float* vec = vecs + i * size_t{_lay.d};
      if (_lay.row_major) {
        PackRecord(_row.data(), vec);
        out.WriteData(_row.data(), _row.size());
        continue;
      }
      EncodeGrouped(vec, _lane);
      if (++_lane == kFastScanBbs) {
        WriteGroup(out, kFastScanBbs);
      }
    }
  }

  bool EncodeInto(byte_type* dst, const float* vecs, size_t n) final {
    if (!_lay.row_major) {
      return false;
    }
    SDB_ASSERT(_centroid.size() == _lay.rd);
    for (size_t i = 0; i < n; ++i) {
      PackRecord(dst + i * size_t{_lay.record_size}, vecs + i * size_t{_lay.d});
    }
    return true;
  }

  std::unique_ptr<QuantizerWriter> CloneForEncode() const final {
    if (!_lay.row_major) {
      return nullptr;
    }
    auto clone = std::make_unique<RaBitQuantizerWriter>(_lay.d, _lay.nb_bits,
                                                        _lay.row_major);
    clone->_centroid = _centroid;
    clone->_centroid_sum = _centroid_sum;
    return clone;
  }

  void Finish(duckdb::WriteStream& out) final {
    if (!_lay.row_major && _lane != 0) {
      WriteGroup(out, _lane);
    }
  }

  uint32_t PendingLanes() const noexcept final {
    return _lay.row_major ? 0U : static_cast<uint32_t>(_lane);
  }

  void Serialize(duckdb::WriteStream& out) const final {
    const auto packed = PackSigns(_signs);
    out.Write<uint64_t>(sizeof(RaBitQStatsHeader) + packed.size());
    out.Write(RaBitQStatsHeader{_lay.nb_bits, _lay.d});
    out.WriteData(packed.data(), packed.size());
  }

  VectorQuantization Kind() const noexcept final {
    return VectorQuantization::RaBitQ;
  }

 private:
  static constexpr bool kL2 = M == VectorMetric::L2Sqr;

  template<typename SetNib>
  float EncodeVector(const float* vec, uint8_t* aux, float* norm_out,
                     SetNib&& set) {
    RotateInto(_signs.data(), vec, _rotated.data(), _lay.d, _lay.rd);
    for (uint32_t j = 0; j < _lay.rd; ++j) {
      _residual[j] = _rotated[j] - _centroid[j];
    }
    float cs_sum = 0.f;
    for (uint32_t sq = 0; sq < _lay.m; ++sq) {
      uint8_t nib = 0;
      for (uint32_t b = 0; b < kFastScanBits; ++b) {
        const uint32_t j = sq * static_cast<uint32_t>(kFastScanBits) + b;
        if (_residual[j] > 0.f) {
          nib = static_cast<uint8_t>(nib | (1U << b));
          cs_sum += _centroid[j];
        }
      }
      set(sq, nib);
    }
    const SignBitFactorsWithError f = VectorFactors(
      _rotated.data(), _lay.rd, _centroid.data(), kL2, _lay.ex_bits > 0);
    if (_lay.ex_bits == 0) {
      std::memcpy(aux, &f, sizeof(SignBitFactors));
    } else {
      std::memcpy(aux, &f, sizeof(SignBitFactorsWithError));
      uint8_t* ex_code = aux + sizeof(SignBitFactorsWithError);
      ExtraBitsFactors ex;
      QuantizeExBits(_residual.data(), _lay.rd, _lay.nb_bits, ex_code, ex, kL2,
                     _centroid.data());
      std::memcpy(ex_code + _lay.ex_code_size, &ex, sizeof(ExtraBitsFactors));
    }
    if (norm_out) {
      float sum = 0.f;
      for (uint32_t j = 0; j < _lay.rd; ++j) {
        sum += _residual[j] * _residual[j];
      }
      *norm_out = std::sqrt(sum);
    }
    return (2.f * cs_sum - _centroid_sum) * _inv_rd_sqrt;
  }

  void EncodeGrouped(const float* vec, size_t lane) {
    _cs[lane] = EncodeVector(vec, _aux.data() + lane * size_t{_lay.storage},
                             nullptr, [this, lane](uint32_t sq, uint8_t nib) {
                               SetPackedNibble(_packed.data(), nib, lane, sq);
                             });
  }

  void PackRecord(byte_type* dst, const float* vec) {
    std::fill_n(dst, _lay.record_size, byte_type{0});
    uint8_t* code = reinterpret_cast<uint8_t*>(dst);
    float norm = 0.f;
    const float cs = EncodeVector(
      vec, code + _lay.RowAuxOffset(), &norm,
      [code](uint32_t sq, uint8_t nib) { SetNibble(code, sq, nib); });
    std::memcpy(dst + _lay.RowCsOffset(), &cs, sizeof(float));
    std::memcpy(dst + _lay.RowNormOffset(), &norm, sizeof(float));
  }

  void WriteGroup(duckdb::WriteStream& out, size_t count) {
    const size_t storage = _lay.storage;
    std::memset(_aux.data() + count * storage, 0,
                (kFastScanBbs - count) * storage);
    std::fill_n(_cs.data() + count, kFastScanBbs - count, 0.f);
    out.WriteData(_packed.data(), _packed.size());
    out.WriteData(_aux.data(), _aux.size());
    out.WriteData(reinterpret_cast<const byte_type*>(_cs.data()),
                  kFastScanBbs * sizeof(float));
    std::memset(_packed.data(), 0, _packed.size());
    _lane = 0;
  }

  RaBitQLayout _lay;
  float _inv_rd_sqrt;
  float _centroid_sum = 0.f;
  size_t _lane = 0;
  TrackedVector<float> _signs;
  TrackedVector<float> _centroid;
  TrackedVector<float> _rotated;
  TrackedVector<float> _residual;
  TrackedVector<uint8_t> _packed;
  TrackedVector<uint8_t> _aux;
  std::array<float, kFastScanBbs> _cs{};
  TrackedVector<byte_type> _row;
};

template<VectorMetric M>
class RaBitQuantizerStats final : public QuantizerStats {
 public:
  RaBitQuantizerStats(uint32_t d, std::span<const byte_type> stats,
                      bool row_major) {
    const RaBitQStatsHeader hdr = ReadPodHeader<RaBitQStatsHeader>(stats);
    SDB_ASSERT(hdr.nb_bits >= kRaBitQMinBits);
    SDB_ASSERT(hdr.nb_bits <= kRaBitQMaxBits);
    SDB_ASSERT(hdr.d == d);
    SDB_ASSERT(stats.size() >=
               sizeof(RaBitQStatsHeader) + SignBytes(RotatedDim(d)));
    _lay = MakeRaBitQLayout(d, hdr.nb_bits, row_major);
    LoadSigns(stats, sizeof(RaBitQStatsHeader), _lay.rd, _signs);
  }
  uint32_t NbBits() const noexcept { return _lay.nb_bits; }
  const RaBitQLayout& Layout() const noexcept { return _lay; }

  VectorQuantization Kind() const noexcept final {
    return VectorQuantization::RaBitQ;
  }

  std::shared_ptr<const QuantizerCodebook> MakeCodebook(
    std::span<const float> query) const final;

  const TrackedVector<float>& Signs() const noexcept { return _signs; }
  uint32_t SrcDim() const noexcept { return _lay.d; }
  uint32_t RotDim() const noexcept { return _lay.rd; }

 private:
  RaBitQLayout _lay;
  TrackedVector<float> _signs;
};

template<VectorMetric M>
class RaBitQuantizerCodebook final : public QuantizerCodebook {
 public:
  RaBitQuantizerCodebook(std::shared_ptr<const RaBitQuantizerStats<M>> stats,
                         std::span<const float> query)
    : _stats{std::move(stats)} {
    Rekey(query);
  }

  void Rekey(std::span<const float> query) {
    _query.assign(query.begin(), query.end());
    const size_t rd = _stats->RotDim();
    _rotated_query.resize(rd);
    RotateInto(_stats->Signs().data(), _query.data(), _rotated_query.data(),
               _stats->SrcDim(), static_cast<uint32_t>(rd));

    TrackedVector<uint8_t> qq;
    _qf = ComputeQueryFactors(_rotated_query.data(), rd,
                              M == VectorMetric::L2Sqr, qq);

    const size_t m = rd / kFastScanBits;
    TrackedVector<float> lut(m * kFastScanKsub);
    for (size_t mi = 0; mi < m; ++mi) {
      const size_t dim_start = mi * kFastScanBits;
      for (size_t code = 0; code < kFastScanKsub; ++code) {
        float ip = 0.f;
        int pc = 0;
        for (size_t off = 0; off < kFastScanBits; ++off) {
          if ((code >> off) & 1) {
            ip += qq[dim_start + off];
            ++pc;
          }
        }
        lut[mi * kFastScanKsub + code] =
          _qf.c1 * ip + _qf.c2 * static_cast<float>(pc);
      }
    }
    _lut.Build(lut.data(), m, kFastScanKsub);
  }

  std::unique_ptr<QuantizerReader> MakeReader() const final;

  const std::shared_ptr<const RaBitQuantizerStats<M>>& StatsPtr()
    const noexcept {
    return _stats;
  }
  const TrackedVector<float>& Signs() const noexcept { return _stats->Signs(); }
  const TrackedVector<float>& RotatedQuery() const noexcept {
    return _rotated_query;
  }
  std::span<const float> Query() const noexcept { return _query; }
  uint32_t SrcDim() const noexcept { return _stats->SrcDim(); }
  uint32_t RotDim() const noexcept { return _stats->RotDim(); }
  uint32_t NbBits() const noexcept { return _stats->NbBits(); }
  const RaBitQLayout& Layout() const noexcept { return _stats->Layout(); }
  const QueryFactors& Factors() const noexcept { return _qf; }
  const FastScanLut& Lut() const noexcept { return _lut; }

 private:
  std::shared_ptr<const RaBitQuantizerStats<M>> _stats;
  TrackedVector<float> _query;
  TrackedVector<float> _rotated_query;
  QueryFactors _qf;
  FastScanLut _lut;
};

template<VectorMetric M>
class RaBitQuantizerReader final : public QuantizerReader {
 public:
  explicit RaBitQuantizerReader(
    std::shared_ptr<const RaBitQuantizerCodebook<M>> cb)
    : _cb{std::move(cb)}, _cur{_cb.get()}, _lay{_cb->Layout()}, _rd{_lay.rd} {
    if (_lay.ex_bits > 0) {
      _sign_bits.resize((_rd + 7) / 8);
    }
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return _lay.BlockSetting();
  }

  void StartCluster(const float* centroid) final {
    SDB_ASSERT(centroid);
    _cluster = centroid;
    RefreshQuery();
  }

  bool SetQuery(std::span<const float> query) final {
    SDB_ASSERT(query.size() == _lay.d);
    if (!_own) {
      _own =
        std::make_unique<RaBitQuantizerCodebook<M>>(_cb->StatsPtr(), query);
      _cur = _own.get();
    } else {
      _own->Rekey(query);
    }
    RefreshQuery();
    return true;
  }

  bool Decode(const byte_type* code, float* out) const final {
    if (!_lay.row_major || !_cluster) {
      return false;
    }
    float norm = 0.f;
    std::memcpy(&norm, code + _lay.RowNormOffset(), sizeof(float));
    const float step = norm / std::sqrt(static_cast<float>(_rd));
    const auto* bits = reinterpret_cast<const uint8_t*>(code);
    _dec_scratch.resize(_rd);
    for (uint32_t j = 0; j < _rd; ++j) {
      const bool one = ((bits[j >> 3] >> (j & 7)) & 1) != 0;
      _dec_scratch[j] = _rot_centroid[j] + (one ? step : -step);
    }
    RotateBack(_cb->Signs().data(), _dec_scratch.data(), out, _lay.d,
               static_cast<uint32_t>(_rd), _fwht_scratch);
    return true;
  }

 private:
  void RefreshQuery() {
    SDB_ASSERT(_cluster);
    const std::span<const float> query = _cur->Query();
    const auto d = query.size();
    const float* centroid = _cluster;

    _rot_centroid.resize(_rd);
    RotateInto(_cb->Signs().data(), centroid, _rot_centroid.data(), _lay.d,
               static_cast<uint32_t>(_rd));

    _qf = _cur->Factors();
    _qf.qr_to_c_l2sqr =
      -ComputeDistance<VectorMetric::L2Sqr>(query.data(), centroid, d);
    _qf.g_error = std::sqrt(_qf.qr_to_c_l2sqr);
    if constexpr (M == VectorMetric::InnerProduct) {
      _qf.q_dot_c =
        ComputeDistance<VectorMetric::InnerProduct>(query.data(), centroid, d);
    }
    if (_lay.ex_bits == 0) {
      return;
    }
    const TrackedVector<float>& rq = _cur->RotatedQuery();
    _q_res.resize(_rd);
    for (size_t j = 0; j < _rd; ++j) {
      _q_res[j] = rq[j] - _rot_centroid[j];
    }
  }

  void ComputeGathered(const byte_type* base, uint32_t record_size,
                       std::span<const uint32_t> ids, score_t threshold,
                       score_t* out) final {
    if (!_lay.row_major) {
      QuantizerReader::ComputeGathered(base, record_size, ids, threshold, out);
      return;
    }
    const float mt = MetricThreshold(threshold);
    for (size_t off = 0; off < ids.size(); off += kFastScanBbs) {
      const size_t take = std::min<size_t>(ids.size() - off, kFastScanBbs);
      const auto sub = ids.subspan(off, take);
      ScoreRows(
        [base, record_size, sub](size_t k) {
          return base + static_cast<size_t>(sub[k]) * record_size;
        },
        take, mt, out + off);
    }
  }

  void ScoreErrors(const byte_type* base, uint32_t record_size,
                   std::span<const uint32_t> ids, std::span<score_t> /*scores*/,
                   score_t* errors) final {
    SDB_ASSERT(_lay.row_major);
    const uint32_t aux_off = _lay.RowAuxOffset();
    Errors(
      [&](size_t i) {
        return base + static_cast<size_t>(ids[i]) * record_size + aux_off;
      },
      ids.size(), errors);
  }

  void BlockErrors(std::span<const byte_type> block, std::span<score_t> scores,
                   score_t* errors) final {
    if (_lay.row_major) {
      const uint32_t aux_off = _lay.RowAuxOffset();
      const size_t stride = _lay.record_size;
      Errors([&](size_t i) { return block.data() + i * stride + aux_off; },
             scores.size(), errors);
      return;
    }
    const size_t group = _lay.GroupBytes();
    const size_t storage = _lay.storage;
    for (size_t first = 0; first < scores.size(); first += kFastScanBbs) {
      const byte_type* aux =
        block.data() + first / kFastScanBbs * group + _lay.AuxOffset();
      const size_t n = std::min<size_t>(kFastScanBbs, scores.size() - first);
      if (_lay.ex_bits > 0) {
        Errors([&](size_t i) { return aux + i * storage; }, n, errors + first);
      } else {
        SDB_ASSERT(storage == sizeof(SignBitFactors));
        Errors([&](size_t i) { return aux + i * sizeof(SignBitFactors); }, n,
               errors + first);
      }
    }
  }

  void ComputeBlock(std::span<const byte_type> block, score_t threshold,
                    score_t* out) final {
    const float mt = MetricThreshold(threshold);
    if (_lay.row_major) {
      SDB_ASSERT(block.size() % _lay.record_size == 0);
      size_t left = block.size() / _lay.record_size;
      const byte_type* rec = block.data();
      const size_t stride = _lay.record_size;
      while (left != 0) {
        const size_t take = std::min<size_t>(left, kFastScanBbs);
        ScoreRows([rec, stride](size_t k) { return rec + k * stride; }, take,
                  mt, out);
        rec += take * stride;
        out += take;
        left -= take;
      }
      return;
    }
    const size_t group_bytes = _lay.GroupBytes();
    SDB_ASSERT(block.size() % group_bytes == 0);
    for (size_t off = 0; off < block.size();
         off += group_bytes, out += kFastScanBbs) {
      ScoreGroup(block.data() + off, mt, out);
    }
  }

  void StartBlocks(std::span<QuantizerReader* const> readers) final {
    SDB_ASSERT(!_lay.row_major);
    _joint.Start(
      readers, [](const QuantizerReader& reader) -> const FastScanLut& {
        return static_cast<const RaBitQuantizerReader&>(reader)._cur->Lut();
      });
  }

  void ComputeBlocks(std::span<QuantizerReader* const> readers,
                     std::span<const byte_type> block,
                     std::span<const score_t> thresholds, score_t* out,
                     size_t stride) final {
    SDB_ASSERT(!_lay.row_major);
    _joint.Score(block, _lay.GroupBytes(), _lay.nsq,
                 [&](size_t q, const byte_type* codes, const uint16_t* accu,
                     size_t first) {
                   auto& peer = static_cast<RaBitQuantizerReader&>(*readers[q]);
                   peer.FinishGroup(codes, accu,
                                    peer.MetricThreshold(thresholds[q]),
                                    out + q * stride + first);
                 });
  }

 private:
  template<typename Aux>
  void Errors(Aux aux_of, size_t n, score_t* errors) const {
    constexpr float kSignDot = 0.79788456f;
    constexpr float kBoundSigmas = 1.9f;
    constexpr float kMetric = M == VectorMetric::L2Sqr ? 2.f : 1.f;
    if (_lay.ex_bits > 0) {
      const float scale =
        std::ldexp(_qf.g_error / kBoundSigmas, -static_cast<int>(_lay.ex_bits));
      for (size_t i = 0; i < n; ++i) {
        const auto* fe =
          reinterpret_cast<const SignBitFactorsWithError*>(aux_of(i));
        errors[i] = scale * fe->f_error;
      }
      return;
    }
    const float unit = kMetric * _qf.g_error /
                       std::sqrt(std::max(1.f, static_cast<float>(_rd) - 1.f));
    const float sign = unit * std::sqrt(1.f - kSignDot * kSignDot);
    for (size_t i = 0; i < n; ++i) {
      SignBitFactors fac;
      std::memcpy(&fac, aux_of(i), sizeof(fac));
      const float dp = fac.dp_multiplier;
      const float spread = sign * std::abs(dp);
      if constexpr (M == VectorMetric::L2Sqr) {
        const float oc2 = fac.or_minus_c_l2sqr;
        const float dev =
          oc2 > 0.f ? unit * std::sqrt(std::max(0.f, dp * dp - oc2)) : 0.f;
        errors[i] = dp > 0.f ? dev : spread;
      } else {
        errors[i] = spread;
      }
    }
  }

  float MetricThreshold(score_t threshold) const noexcept {
    return M == VectorMetric::L2Sqr ? -threshold : threshold;
  }

  void ScoreGroup(const byte_type* codes, float mt, score_t* out) {
    AccumulateFastScan(codes, _cur->Lut().Packed(), _lay.nsq, _accu.data());
    FinishGroup(codes, _accu.data(), mt, out);
  }

  void FinishGroup(const byte_type* codes, const uint16_t* accu, float mt,
                   score_t* out) {
    const byte_type* aux = codes + _lay.AuxOffset();
    const auto* cs = reinterpret_cast<const float*>(codes + _lay.CsOffset());
    const size_t storage = _lay.storage;
    Finish(
      accu, [aux, storage](size_t i) { return aux + i * storage; },
      [this, codes](size_t i) {
        UnpackSignBits(codes, _lay.nsq, i, _sign_bits.data());
        return const_cast<const uint8_t*>(_sign_bits.data());
      },
      cs, kFastScanBbs, mt, out);
  }

  template<typename Row>
  void ScoreRows(Row row, size_t count, float mt, score_t* out) {
    _packed.resize(_lay.group_code_bytes);
    PackFastScanRows(row, count, 0, _lay.nsq, _packed.data());
    for (size_t i = 0; i < count; ++i) {
      std::memcpy(&_rm_cs[i], row(i) + _lay.RowCsOffset(), sizeof(float));
    }
    const uint32_t aux_off = _lay.RowAuxOffset();
    AccumulateFastScan(_packed.data(), _cur->Lut().Packed(), _lay.nsq,
                       _accu.data());
    Finish(
      _accu.data(), [row, aux_off](size_t i) { return row(i) + aux_off; },
      [row](size_t i) { return reinterpret_cast<const uint8_t*>(row(i)); },
      _rm_cs.data(), count, mt, out);
  }

  template<typename Aux, typename Signs>
  void Finish(const uint16_t* accu, Aux aux, Signs signs, const float* cs,
              size_t count, float mt, score_t* out) {
    const FastScanLut& lut = _cur->Lut();
    for (size_t i = 0; i < count; ++i) {
      const float normalized = lut.Decode(accu[i]) - cs[i];
      const auto* fac = reinterpret_cast<const SignBitFactors*>(aux(i));
      out[i] = Adjusted1Bit(normalized, *fac, _qf);
    }
    if (_lay.ex_bits > 0) {
      Refine(aux, signs, count, mt, out);
    }
    if constexpr (M == VectorMetric::L2Sqr) {
      for (size_t i = 0; i < count; ++i) {
        out[i] = -out[i];
      }
    }
  }

  template<typename Aux, typename Signs>
  void Refine(Aux aux, Signs signs, size_t count, float threshold,
              score_t* out) {
    const float qr_base =
      M == VectorMetric::L2Sqr ? _qf.qr_to_c_l2sqr : _qf.q_dot_c;
    for (size_t i = 0; i < count; ++i) {
      const byte_type* rec = aux(i);
      const auto* fe = reinterpret_cast<const SignBitFactorsWithError*>(rec);
      if (!ShouldRefine(out[i], fe->f_error, _qf.g_error, threshold,
                        M != VectorMetric::L2Sqr)) {
        continue;
      }
      const uint8_t* ex_code = rec + sizeof(SignBitFactorsWithError);
      const auto* ex_fac =
        reinterpret_cast<const ExtraBitsFactors*>(ex_code + _lay.ex_code_size);
      out[i] =
        FullMultibitDistance(signs(i), ex_code, *ex_fac, _q_res.data(), qr_base,
                             _rd, _lay.ex_bits, M == VectorMetric::L2Sqr);
    }
  }

  std::shared_ptr<const RaBitQuantizerCodebook<M>> _cb;
  const RaBitQuantizerCodebook<M>* _cur;
  std::unique_ptr<RaBitQuantizerCodebook<M>> _own;
  RaBitQLayout _lay;
  size_t _rd;
  const float* _cluster = nullptr;
  QueryFactors _qf;
  TrackedVector<float> _rot_centroid;
  TrackedVector<float> _q_res;
  TrackedVector<uint8_t> _sign_bits;
  TrackedVector<uint8_t> _packed;
  mutable TrackedVector<float> _dec_scratch;
  mutable TrackedVector<float> _fwht_scratch;
  std::array<float, kFastScanBbs> _rm_cs{};
  std::array<uint16_t, kFastScanBbs> _accu;
  JointFastScan _joint;
};

template<VectorMetric M>
std::unique_ptr<QuantizerReader> RaBitQuantizerCodebook<M>::MakeReader() const {
  return MakeReaderT<RaBitQuantizerCodebook<M>, RaBitQuantizerReader<M>>(this);
}

template<VectorMetric M>
std::shared_ptr<const QuantizerCodebook> RaBitQuantizerStats<M>::MakeCodebook(
  std::span<const float> query) const {
  return MakeCodebookT<RaBitQuantizerStats<M>, RaBitQuantizerCodebook<M>>(
    this, query);
}

}  // namespace

std::unique_ptr<QuantizerWriter> MakeRaBitQWriter(VectorMetric metric,
                                                  uint32_t d, uint32_t nb_bits,
                                                  bool row_major) {
  return MakeWriterWithMetric<RaBitQuantizerWriter>(metric, d, nb_bits,
                                                    row_major);
}

std::shared_ptr<const QuantizerStats> MakeRaBitQStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats,
  bool row_major) {
  return MakeStatsWithMetric<RaBitQuantizerStats>(metric, d, stats, row_major);
}

}  // namespace irs::quantizers

#pragma clang diagnostic pop
