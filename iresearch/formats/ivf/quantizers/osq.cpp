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

#include <limits>

#include "iresearch/formats/ivf/quantizers/common.hpp"

namespace irs::quantizers {
namespace {

struct OsqStatsHeader {
  uint8_t layout;
  uint8_t bits;
  uint8_t query_bits;
  uint8_t reserved;
  uint32_t d;
};

static_assert(sizeof(OsqStatsHeader) == 8);
static_assert(std::has_unique_object_representations_v<OsqStatsHeader>);

constexpr uint8_t kOsqLayout = 1;
constexpr double kOsqLambda = 0.1;
constexpr uint32_t kOsqIters = 5;
constexpr std::array<double, 8> kOsqGrid{0.798, 1.493, 2.051, 2.514,
                                         2.916, 3.278, 3.611, 3.922};

constexpr double OsqStepVariance(uint32_t bits) noexcept {
  switch (bits) {
    case 1:
      return 0.1427;
    case 2:
      return 0.1199;
    default:
      return 1.0 / 12.0;
  }
}

struct OsqTerms {
  float lower = 0.f;
  float step = 0.f;
  float extra = 0.f;
  float sum = 0.f;
};

static_assert(sizeof(OsqTerms) == 4 * sizeof(float));

enum class OsqPacking : uint8_t {
  Planes,
  Nibbles,
  Bytes,
};

struct OsqLayout {
  uint32_t d = 0;
  uint32_t bits = 1;
  uint32_t query_bits = 4;
  OsqPacking packing = OsqPacking::Planes;
  uint32_t plane_bytes = 0;
  uint32_t half = 0;
  uint32_t code_bytes = 0;
  uint32_t record_size = 0;
  uint32_t query_size = 0;
  int32_t query_offset = 0;
};

OsqLayout MakeOsqLayout(uint32_t d, uint32_t bits,
                        uint32_t query_bits) noexcept {
  OsqLayout l;
  l.d = d;
  l.bits = bits;
  l.query_bits = query_bits;
  l.plane_bytes = (d + 7) / 8;
  if (bits <= 2) {
    l.packing = OsqPacking::Planes;
    l.code_bytes = bits * l.plane_bytes;
    l.query_size = l.plane_bytes * 8;
  } else if (bits == 4) {
    l.packing = OsqPacking::Nibbles;
    l.half = (d + 1) / 2;
    l.code_bytes = l.half;
    l.query_size = 2 * l.half;
  } else {
    l.packing = OsqPacking::Bytes;
    l.code_bytes = d;
    l.query_size = d;
  }
  l.record_size = l.code_bytes + static_cast<uint32_t>(sizeof(OsqTerms));
  l.query_offset = query_bits == 8 ? 128 : 0;
  return l;
}

using F64x8 = simd::Vec<double, 8>;

struct OsqMoments {
  double lo = 0.0;
  double hi = 0.0;
  double sum = 0.0;
  double sum2 = 0.0;
};

OsqMoments OsqMomentsOf(const float* v, uint32_t d) noexcept {
  constexpr auto kInf = std::numeric_limits<float>::infinity();
  simd::F32x8 lo = simd::F32x8{} + kInf;
  simd::F32x8 hi = simd::F32x8{} - kInf;
  F64x8 sum{};
  F64x8 sum2{};
  uint32_t i = 0;
  for (; i + 8 <= d; i += 8) {
    const auto f = simd::Load<simd::F32x8>(v + i);
    lo = __builtin_elementwise_minnum(lo, f);
    hi = __builtin_elementwise_maxnum(hi, f);
    const auto x = __builtin_convertvector(f, F64x8);
    sum += x;
    sum2 += x * x;
  }
  OsqMoments m{.lo = kInf,
               .hi = -kInf,
               .sum = simd::ReduceAdd(sum),
               .sum2 = simd::ReduceAdd(sum2)};
  for (uint32_t j = 0; j < simd::kLanes<simd::F32x8>; ++j) {
    m.lo = std::min(m.lo, double{lo[j]});
    m.hi = std::max(m.hi, double{hi[j]});
  }
  for (; i < d; ++i) {
    const double x = v[i];
    m.lo = std::min(m.lo, x);
    m.hi = std::max(m.hi, x);
    m.sum += x;
    m.sum2 += x * x;
  }
  return m;
}

struct OsqCounts {
  double k = 0.0;
  double k2 = 0.0;
  double xk = 0.0;
};

template<bool kCodes>
OsqCounts OsqCountsOf(const float* v, uint32_t d, double a, double b,
                      double step, uint8_t* codes) noexcept {
  const double inv = step > 0.0 ? 1.0 / step : 0.0;
  const F64x8 va = F64x8{} + a;
  const F64x8 vb = F64x8{} + b;
  F64x8 k{};
  F64x8 k2{};
  F64x8 xk{};
  uint32_t i = 0;
  for (; i + 8 <= d; i += 8) {
    const auto x =
      __builtin_convertvector(simd::Load<simd::F32x8>(v + i), F64x8);
    const auto c = __builtin_elementwise_round(
      (__builtin_elementwise_minnum(__builtin_elementwise_maxnum(x, va), vb) -
       va) *
      inv);
    k += c;
    k2 += c * c;
    xk += x * c;
    if constexpr (kCodes) {
      const auto bytes = __builtin_convertvector(c, simd::U8x8);
      std::memcpy(codes + i, &bytes, sizeof(bytes));
    }
  }
  OsqCounts out{.k = simd::ReduceAdd(k),
                .k2 = simd::ReduceAdd(k2),
                .xk = simd::ReduceAdd(xk)};
  for (; i < d; ++i) {
    const double x = v[i];
    const double c = std::round((std::clamp(x, a, b) - a) * inv);
    out.k += c;
    out.k2 += c * c;
    out.xk += x * c;
    if constexpr (kCodes) {
      codes[i] = static_cast<uint8_t>(c);
    }
  }
  return out;
}

double OsqLoss(const OsqMoments& m, const OsqCounts& c, uint32_t d, double a,
               double step) noexcept {
  const double cross = a * m.sum + step * c.xk;
  const double xe = m.sum2 - cross;
  const double e = m.sum2 - 2.0 * cross + static_cast<double>(d) * a * a +
                   2.0 * a * step * c.k + step * step * c.k2;
  return (1.0 - kOsqLambda) * xe * xe / m.sum2 + kOsqLambda * e;
}

double OsqDot(const float* x, const float* y, uint32_t d) noexcept {
  F64x8 acc{};
  uint32_t i = 0;
  for (; i + 8 <= d; i += 8) {
    acc += __builtin_convertvector(simd::Load<simd::F32x8>(x + i), F64x8) *
           __builtin_convertvector(simd::Load<simd::F32x8>(y + i), F64x8);
  }
  double dot = simd::ReduceAdd(acc);
  for (; i < d; ++i) {
    dot += double{x[i]} * y[i];
  }
  return dot;
}

OsqTerms OsqQuantize(const float* v, uint32_t d, uint32_t bits,
                     uint8_t* codes) noexcept {
  const auto m = OsqMomentsOf(v, d);
  const auto n = static_cast<double>(d);
  const double mean = d != 0 ? m.sum / n : 0.0;
  const double sd =
    d != 0 ? std::sqrt(std::max(m.sum2 / n - mean * mean, 0.0)) : 0.0;
  const double grid = kOsqGrid[bits - 1];
  double a = d != 0 ? std::clamp(mean - grid * sd, m.lo, m.hi) : 0.0;
  double b = d != 0 ? std::clamp(mean + grid * sd, m.lo, m.hi) : 0.0;
  const auto span = static_cast<double>((1U << bits) - 1);
  if (b > a && m.sum2 > 0.0) {
    auto counts = OsqCountsOf<false>(v, d, a, b, (b - a) / span, nullptr);
    double loss = OsqLoss(m, counts, d, a, (b - a) / span);
    const double scale = (1.0 - kOsqLambda) / m.sum2;
    for (uint32_t it = 0; it < kOsqIters; ++it) {
      const double s = counts.k / span;
      const double s2 = counts.k2 / (span * span);
      const double xs = counts.xk / span;
      const double daa = n - 2.0 * s + s2;
      const double dab = s - s2;
      const double dbb = s2;
      const double dax = m.sum - xs;
      const double dbx = xs;
      const double m0 = scale * dax * dax + kOsqLambda * daa;
      const double m1 = scale * dax * dbx + kOsqLambda * dab;
      const double mb = scale * dbx * dbx + kOsqLambda * dbb;
      const double det = m0 * mb - m1 * m1;
      if (det == 0.0) {
        break;
      }
      const double na = (mb * dax - m1 * dbx) / det;
      const double nb = (m0 * dbx - m1 * dax) / det;
      if (std::fabs(a - na) < 1e-8 && std::fabs(b - nb) < 1e-8) {
        break;
      }
      if (!(nb > na)) {
        break;
      }
      const double next_step = (nb - na) / span;
      const auto next_counts =
        OsqCountsOf<false>(v, d, na, nb, next_step, nullptr);
      const double next = OsqLoss(m, next_counts, d, na, next_step);
      if (next > loss) {
        break;
      }
      a = na;
      b = nb;
      loss = next;
      counts = next_counts;
    }
  }
  const double step = b > a ? (b - a) / span : 0.0;
  const auto counts = OsqCountsOf<true>(v, d, a, b, step, codes);
  return {.lower = static_cast<float>(a),
          .step = static_cast<float>(step),
          .extra = static_cast<float>(m.sum2),
          .sum = static_cast<float>(counts.k)};
}

template<typename Dots>
IRS_FORCE_INLINE int32_t OsqNibbleDotOf(const uint8_t* code, uint32_t half,
                                        const int8_t* qlo,
                                        const int8_t* qhi) noexcept {
  simd::I32x8 acc{};
  uint32_t j = 0;
  for (; j + 32 <= half; j += 32) {
    const auto v = simd::Load<simd::U8x32>(code + j);
    acc += Dots::template Widen<32>(Dots::template MulAdd<32>(
      Dots::template MulAdd<32>({}, v & 0x0F, simd::Load<simd::I8x32>(qlo + j)),
      v >> 4, simd::Load<simd::I8x32>(qhi + j)));
  }
  int32_t sum = simd::ReduceAdd(acc);
  for (; j < half; ++j) {
    sum += int32_t{static_cast<uint8_t>(code[j] & 0x0F)} * qlo[j] +
           int32_t{static_cast<uint8_t>(code[j] >> 4)} * qhi[j];
  }
  return sum;
}

template<typename Dots>
IRS_FORCE_INLINE int32_t OsqByteDotOf(const uint8_t* code, uint32_t d,
                                      const int8_t* q, bool wide) noexcept {
  simd::I32x8 acc{};
  uint32_t i = 0;
  if (wide) {
    for (; i + 16 <= d; i += 16) {
      acc = simd::DotI16<16>(
        acc,
        __builtin_convertvector(simd::Load<simd::U8x16>(code + i),
                                simd::I16x16),
        __builtin_convertvector(simd::Load<simd::I8x16>(q + i), simd::I16x16));
    }
  } else {
    for (; i + 32 <= d; i += 32) {
      acc += Dots::template Widen<32>(Dots::template MulAdd<32>(
        {}, simd::Load<simd::U8x32>(code + i), simd::Load<simd::I8x32>(q + i)));
    }
  }
  int32_t sum = simd::ReduceAdd(acc);
  for (; i < d; ++i) {
    sum += int32_t{code[i]} * q[i];
  }
  return sum;
}

#ifdef IRS_DOTPROD_DISPATCH
IRS_TARGET_DOTPROD int32_t OsqNibbleDotDotprod(const uint8_t* code,
                                               uint32_t half, const int8_t* qlo,
                                               const int8_t* qhi) noexcept {
  return OsqNibbleDotOf<simd::QuadDots>(code, half, qlo, qhi);
}

IRS_TARGET_DOTPROD int32_t OsqByteDotDotprod(const uint8_t* code, uint32_t d,
                                             const int8_t* q,
                                             bool wide) noexcept {
  return OsqByteDotOf<simd::QuadDots>(code, d, q, wide);
}
#endif

int32_t OsqNibbleDot(const uint8_t* code, uint32_t half, const int8_t* qlo,
                     const int8_t* qhi) noexcept {
#ifdef IRS_DOTPROD_DISPATCH
  if (HasDotprod()) {
    return OsqNibbleDotDotprod(code, half, qlo, qhi);
  }
#endif
  return OsqNibbleDotOf<simd::Dots>(code, half, qlo, qhi);
}

int32_t OsqByteDot(const uint8_t* code, uint32_t d, const int8_t* q,
                   bool wide) noexcept {
#ifdef IRS_DOTPROD_DISPATCH
  if (!wide && HasDotprod()) {
    return OsqByteDotDotprod(code, d, q, wide);
  }
#endif
  return OsqByteDotOf<simd::Dots>(code, d, q, wide);
}

uint32_t OsqAndPopcount(const uint8_t* a, const uint8_t* b,
                        uint32_t bytes) noexcept {
  uint32_t count = 0;
  uint32_t p = 0;
  for (; p + 8 <= bytes; p += 8) {
    uint64_t x = 0;
    uint64_t y = 0;
    std::memcpy(&x, a + p, sizeof(x));
    std::memcpy(&y, b + p, sizeof(y));
    count += static_cast<uint32_t>(std::popcount(x & y));
  }
  for (; p < bytes; ++p) {
    count +=
      static_cast<uint32_t>(std::popcount(static_cast<uint32_t>(a[p] & b[p])));
  }
  return count;
}

template<typename Dots>
IRS_FORCE_INLINE int32_t OsqNibblePairOf(const uint8_t* a, const uint8_t* b,
                                         uint32_t half) noexcept {
  simd::I32x8 acc{};
  uint32_t j = 0;
  for (; j + 32 <= half; j += 32) {
    const auto va = simd::Load<simd::U8x32>(a + j);
    const auto vb = simd::Load<simd::U8x32>(b + j);
    acc += Dots::template Widen<32>(Dots::template MulAdd<32>(
      Dots::template MulAdd<32>({}, va & 0x0F,
                                std::bit_cast<simd::I8x32>(vb & 0x0F)),
      va >> 4, std::bit_cast<simd::I8x32>(vb >> 4)));
  }
  int32_t sum = simd::ReduceAdd(acc);
  for (; j < half; ++j) {
    sum += int32_t{static_cast<uint8_t>(a[j] & 0x0F)} * (b[j] & 0x0F) +
           int32_t{static_cast<uint8_t>(a[j] >> 4)} * (b[j] >> 4);
  }
  return sum;
}

template<typename Dots>
IRS_FORCE_INLINE int32_t OsqBytePairOf(const uint8_t* a, const uint8_t* b,
                                       uint32_t d, bool wide) noexcept {
  simd::I32x8 acc{};
  uint32_t i = 0;
  if (wide) {
    for (; i + 16 <= d; i += 16) {
      acc = simd::DotI16<16>(
        acc,
        __builtin_convertvector(simd::Load<simd::U8x16>(a + i), simd::I16x16),
        __builtin_convertvector(simd::Load<simd::U8x16>(b + i), simd::I16x16));
    }
  } else {
    for (; i + 32 <= d; i += 32) {
      acc += Dots::template Widen<32>(Dots::template MulAdd<32>(
        {}, simd::Load<simd::U8x32>(a + i), simd::Load<simd::I8x32>(b + i)));
    }
  }
  int32_t sum = simd::ReduceAdd(acc);
  for (; i < d; ++i) {
    sum += int32_t{a[i]} * b[i];
  }
  return sum;
}

#ifdef IRS_DOTPROD_DISPATCH
IRS_TARGET_DOTPROD int32_t OsqNibblePairDotprod(const uint8_t* a,
                                                const uint8_t* b,
                                                uint32_t half) noexcept {
  return OsqNibblePairOf<simd::QuadDots>(a, b, half);
}

IRS_TARGET_DOTPROD int32_t OsqBytePairDotprod(const uint8_t* a,
                                              const uint8_t* b, uint32_t d,
                                              bool wide) noexcept {
  return OsqBytePairOf<simd::QuadDots>(a, b, d, wide);
}
#endif

int32_t OsqNibblePair(const uint8_t* a, const uint8_t* b,
                      uint32_t half) noexcept {
#ifdef IRS_DOTPROD_DISPATCH
  if (HasDotprod()) {
    return OsqNibblePairDotprod(a, b, half);
  }
#endif
  return OsqNibblePairOf<simd::Dots>(a, b, half);
}

int32_t OsqBytePair(const uint8_t* a, const uint8_t* b, uint32_t d,
                    bool wide) noexcept {
#ifdef IRS_DOTPROD_DISPATCH
  if (!wide && HasDotprod()) {
    return OsqBytePairDotprod(a, b, d, wide);
  }
#endif
  return OsqBytePairOf<simd::Dots>(a, b, d, wide);
}

int32_t OsqPairDot(const OsqLayout& lay, const uint8_t* a,
                   const uint8_t* b) noexcept {
  switch (lay.packing) {
    case OsqPacking::Planes: {
      const uint32_t pb = lay.plane_bytes;
      const auto low = static_cast<int32_t>(OsqAndPopcount(a, b, pb));
      if (lay.bits == 1) {
        return low;
      }
      const auto cross = static_cast<int32_t>(OsqAndPopcount(a, b + pb, pb) +
                                              OsqAndPopcount(a + pb, b, pb));
      const auto high =
        static_cast<int32_t>(OsqAndPopcount(a + pb, b + pb, pb));
      return low + 2 * cross + 4 * high;
    }
    case OsqPacking::Nibbles:
      return OsqNibblePair(a, b, lay.half);
    case OsqPacking::Bytes:
      return OsqBytePair(a, b, lay.d, lay.bits == 8);
  }
  return 0;
}

uint32_t OsqCodeAt(const OsqLayout& lay, const uint8_t* code,
                   uint32_t i) noexcept {
  switch (lay.packing) {
    case OsqPacking::Planes: {
      uint32_t k = 0;
      for (uint32_t p = 0; p < lay.bits; ++p) {
        k |= (BqBit(code + p * lay.plane_bytes, i) ? 1U : 0U) << p;
      }
      return k;
    }
    case OsqPacking::Nibbles:
      return i < lay.half ? code[i] & 0x0FU : code[i - lay.half] >> 4;
    case OsqPacking::Bytes:
      return code[i];
  }
  return 0;
}

void OsqPack(const OsqLayout& lay, const uint8_t* k, uint8_t* out) noexcept {
  std::fill_n(out, lay.code_bytes, uint8_t{0});
  switch (lay.packing) {
    case OsqPacking::Planes:
      for (uint32_t i = 0; i < lay.d; ++i) {
        for (uint32_t p = 0; p < lay.bits; ++p) {
          if (((k[i] >> p) & 1U) != 0) {
            uint8_t& byte = out[p * lay.plane_bytes + i / 8];
            byte = static_cast<uint8_t>(byte | (1U << (i % 8)));
          }
        }
      }
      return;
    case OsqPacking::Nibbles:
      for (uint32_t i = 0; i < lay.d; ++i) {
        if (i < lay.half) {
          out[i] = static_cast<uint8_t>(out[i] | k[i]);
        } else {
          out[i - lay.half] =
            static_cast<uint8_t>(out[i - lay.half] | (k[i] << 4));
        }
      }
      return;
    case OsqPacking::Bytes:
      std::copy_n(k, lay.d, out);
      return;
  }
}

template<VectorMetric M>
class OsqQuantizerWriter final : public QuantizerWriter {
 public:
  OsqQuantizerWriter(uint32_t d, uint32_t bits, uint32_t query_bits)
    : _lay{MakeOsqLayout(d, bits, query_bits)},
      _centroid(d, 0.f),
      _res(d),
      _codes(d) {}

  void Train(const float* /*vecs*/, size_t /*n*/) final {}

  void SetClusterCentroid(const float* centroid) final {
    std::copy_n(centroid, _lay.d, _centroid.data());
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1, .record_size = _lay.record_size};
  }

  void Encode(duckdb::WriteStream& out, const float* vecs, size_t n) final {
    _row.resize(_lay.record_size);
    for (size_t r = 0; r < n; ++r) {
      EncodeRow(vecs + r * _lay.d, _row.data());
      out.WriteData(_row.data(), _row.size());
    }
  }

  bool EncodeInto(byte_type* dst, const float* vecs, size_t n) final {
    for (size_t r = 0; r < n; ++r) {
      EncodeRow(vecs + r * _lay.d, dst + r * _lay.record_size);
    }
    return true;
  }

  std::unique_ptr<QuantizerWriter> CloneForEncode() const final {
    auto out =
      std::make_unique<OsqQuantizerWriter>(_lay.d, _lay.bits, _lay.query_bits);
    out->_centroid = _centroid;
    return out;
  }

  void Finish(duckdb::WriteStream& /*out*/) final {}

  void Serialize(duckdb::WriteStream& out) const final {
    out.Write<uint64_t>(sizeof(OsqStatsHeader));
    out.Write(
      OsqStatsHeader{.layout = kOsqLayout,
                     .bits = static_cast<uint8_t>(_lay.bits),
                     .query_bits = static_cast<uint8_t>(_lay.query_bits),
                     .reserved = 0,
                     .d = _lay.d});
  }

  VectorQuantization Kind() const noexcept final {
    return VectorQuantization::OSQ;
  }

 private:
  void EncodeRow(const float* x, byte_type* out) {
    for (uint32_t i = 0; i < _lay.d; ++i) {
      _res[i] = x[i] - _centroid[i];
    }
    OsqTerms terms = OsqQuantize(_res.data(), _lay.d, _lay.bits, _codes.data());
    if constexpr (M == VectorMetric::InnerProduct) {
      terms.extra = static_cast<float>(OsqDot(x, _centroid.data(), _lay.d));
    }
    OsqPack(_lay, _codes.data(), reinterpret_cast<uint8_t*>(out));
    std::memcpy(out + _lay.code_bytes, &terms, sizeof(terms));
  }

  OsqLayout _lay;
  std::vector<float> _centroid;
  std::vector<float> _res;
  std::vector<uint8_t> _codes;
  std::vector<byte_type> _row;
};

template<VectorMetric M>
class OsqQuantizerStats final : public QuantizerStats {
 public:
  OsqQuantizerStats(uint32_t d, std::span<const byte_type> stats) {
    const auto hdr = ReadPodHeader<OsqStatsHeader>(stats);
    SDB_ASSERT(hdr.layout == kOsqLayout);
    SDB_ASSERT(hdr.d == d);
    SDB_ASSERT(OSQBitsValid(hdr.bits));
    _lay = MakeOsqLayout(d, hdr.bits, hdr.query_bits);
  }

  VectorQuantization Kind() const noexcept final {
    return VectorQuantization::OSQ;
  }

  std::shared_ptr<const QuantizerCodebook> MakeCodebook(
    std::span<const float> query) const final;

  const OsqLayout& Layout() const noexcept { return _lay; }

 private:
  OsqLayout _lay;
};

template<VectorMetric M>
class OsqQuantizerCodebook final : public QuantizerCodebook {
 public:
  OsqQuantizerCodebook(std::shared_ptr<const OsqQuantizerStats<M>> stats,
                       std::span<const float> query)
    : _stats{std::move(stats)}, _query(query.begin(), query.end()) {}

  void Rekey(std::span<const float> query) {
    _query.assign(query.begin(), query.end());
  }

  std::unique_ptr<QuantizerReader> MakeReader() const final;

  const std::shared_ptr<const OsqQuantizerStats<M>>& StatsPtr() const noexcept {
    return _stats;
  }
  const OsqQuantizerStats<M>& Stats() const noexcept { return *_stats; }
  std::span<const float> Query() const noexcept { return _query; }

 private:
  std::shared_ptr<const OsqQuantizerStats<M>> _stats;
  std::vector<float> _query;
};

template<VectorMetric M>
class OsqQuantizerReader final : public QuantizerReader {
 public:
  explicit OsqQuantizerReader(std::shared_ptr<const OsqQuantizerCodebook<M>> cb)
    : _cb{std::move(cb)},
      _cur{_cb.get()},
      _lay{_cb->Stats().Layout()},
      _q(_lay.query_size, 0),
      _res(_lay.d),
      _codes(_lay.d) {}

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1, .record_size = _lay.record_size};
  }

  void StartCluster(const float* centroid) final {
    SDB_ASSERT(centroid);
    _cluster = centroid;
    if constexpr (M == VectorMetric::InnerProduct) {
      _centroid_dot = static_cast<float>(OsqDot(centroid, centroid, _lay.d));
    }
    KeyQuery();
  }

  void ComputeBlock(std::span<const byte_type> block, score_t /*threshold*/,
                    score_t* out) final {
    SDB_ASSERT(block.size() % _lay.record_size == 0);
    const size_t rows = block.size() / _lay.record_size;
    for (size_t i = 0; i < rows; ++i) {
      out[i] = ScoreRow(block.data() + i * _lay.record_size);
    }
  }

  void ComputeGathered(const byte_type* base, uint32_t record_size,
                       std::span<const uint32_t> ids, score_t /*threshold*/,
                       score_t* out) final {
    ScoreGatheredRows(base, record_size, ids, out,
                      [this](const byte_type* r) { return ScoreRow(r); });
  }

  void ScoreErrors(const byte_type* base, uint32_t record_size,
                   std::span<const uint32_t> ids, std::span<score_t> /*scores*/,
                   score_t* errors) final {
    Errors(
      [&](size_t i) {
        return base + static_cast<size_t>(ids[i]) * record_size;
      },
      ids.size(), errors);
  }

  void BlockErrors(std::span<const byte_type> block, std::span<score_t> scores,
                   score_t* errors) final {
    Errors([&](size_t i) { return block.data() + i * _lay.record_size; },
           scores.size(), errors);
  }

  bool Decode(const byte_type* code, float* out) const final {
    if (!_cluster) {
      return false;
    }
    const OsqTerms t = RowTerms(code);
    const auto* c = reinterpret_cast<const uint8_t*>(code);
    float scale = 1.f;
    if constexpr (M == VectorMetric::L2Sqr) {
      double norm2 = 0.0;
      for (uint32_t i = 0; i < _lay.d; ++i) {
        const float v =
          t.lower + t.step * static_cast<float>(OsqCodeAt(_lay, c, i));
        norm2 += double{v} * v;
      }
      if (norm2 > 0.0) {
        scale = static_cast<float>(std::sqrt(t.extra / norm2));
      }
    }
    for (uint32_t i = 0; i < _lay.d; ++i) {
      out[i] =
        _cluster[i] +
        scale * (t.lower + t.step * static_cast<float>(OsqCodeAt(_lay, c, i)));
    }
    return true;
  }

  bool SetQuery(std::span<const float> query) final {
    if (!_own) {
      _own = std::make_unique<OsqQuantizerCodebook<M>>(_cb->StatsPtr(), query);
      _cur = _own.get();
    } else {
      _own->Rekey(query);
    }
    if (_cluster) {
      KeyQuery();
    }
    return true;
  }

  bool SupportsPairScores() const noexcept final { return _cluster; }

  bool PreparePairTerms(const byte_type* /*base*/, uint32_t /*record_size*/,
                        uint64_t rows, std::vector<float>& terms) final {
    if (!SupportsPairScores()) {
      return false;
    }
    terms.assign(rows, 0.f);
    return rows != 0;
  }

  void ScorePairBatch(const byte_type* base, uint32_t record_size,
                      std::span<const float> /*terms*/, uint32_t from,
                      std::span<const uint32_t> ids, score_t* out) final {
    const byte_type* a = base + size_t{from} * record_size;
    const OsqTerms ta = RowTerms(a);
    const float d = static_cast<float>(_lay.d);
    for (size_t k = 0; k < ids.size(); ++k) {
      const byte_type* b = base + static_cast<size_t>(ids[k]) * record_size;
      const OsqTerms tb = RowTerms(b);
      const auto both =
        static_cast<float>(OsqPairDot(_lay, reinterpret_cast<const uint8_t*>(a),
                                      reinterpret_cast<const uint8_t*>(b)));
      const float s = d * ta.lower * tb.lower + ta.lower * tb.step * tb.sum +
                      tb.lower * ta.step * ta.sum + ta.step * tb.step * both;
      out[k] = Finish(s, ta.extra, tb.extra);
    }
  }

 private:
  template<typename Row>
  void Errors(Row row, size_t n, score_t* errors) const {
    constexpr float kMetric = M == VectorMetric::L2Sqr ? 2.f : 1.f;
    const auto d = static_cast<float>(_lay.d);
    const auto span = static_cast<float>((1U << _lay.bits) - 1);
    const auto grid = static_cast<float>(kOsqGrid[_lay.bits - 1]);
    const auto row_unit = static_cast<float>(OsqStepVariance(_lay.bits));
    const float query_norm2 = _query_norm2;
    const float query_var = _query.step * _query.step / 12.f;
    for (size_t i = 0; i < n; ++i) {
      const OsqTerms t = RowTerms(row(i));
      float row_norm2 = 0.f;
      if constexpr (M == VectorMetric::L2Sqr) {
        row_norm2 = t.extra;
      } else {
        const float mean = t.lower + t.step * span / 2.f;
        const float sd = t.step * span / (2.f * grid);
        row_norm2 = d * (mean * mean + sd * sd);
      }
      const float row_var = row_unit * t.step * t.step;
      errors[i] =
        kMetric * std::sqrt(row_norm2 * query_var + query_norm2 * row_var);
    }
  }

  OsqTerms RowTerms(const byte_type* code) const noexcept {
    OsqTerms t;
    std::memcpy(&t, code + _lay.code_bytes, sizeof(t));
    return t;
  }

  score_t Finish(float s, float query_extra, float row_extra) const noexcept {
    if constexpr (M == VectorMetric::L2Sqr) {
      return -(query_extra + row_extra - 2.f * s);
    } else {
      return s + query_extra + row_extra - _centroid_dot;
    }
  }

  void KeyQuery() {
    const auto query = _cur->Query();
    for (uint32_t i = 0; i < _lay.d; ++i) {
      _res[i] = query[i] - _cluster[i];
    }
    _query = OsqQuantize(_res.data(), _lay.d, _lay.query_bits, _codes.data());
    _query_norm2 = _query.extra;
    if constexpr (M == VectorMetric::InnerProduct) {
      _query.extra = static_cast<float>(OsqDot(query.data(), _cluster, _lay.d));
    }
    std::fill(_q.begin(), _q.end(), int8_t{0});
    for (uint32_t i = 0; i < _lay.d; ++i) {
      _q[i] = static_cast<int8_t>(int32_t{_codes[i]} - _lay.query_offset);
    }
  }

  int32_t CodeDot(const uint8_t* code) const noexcept {
    switch (_lay.packing) {
      case OsqPacking::Planes: {
        int32_t dot = BitPlaneSum(code, _lay.plane_bytes, _q.data());
        if (_lay.bits == 2) {
          dot += 2 * BitPlaneSum(code + _lay.plane_bytes, _lay.plane_bytes,
                                 _q.data());
        }
        return dot;
      }
      case OsqPacking::Nibbles:
        return OsqNibbleDot(code, _lay.half, _q.data(), _q.data() + _lay.half);
      case OsqPacking::Bytes:
        return OsqByteDot(code, _lay.d, _q.data(), _lay.bits == 8);
    }
    return 0;
  }

  score_t ScoreRow(const byte_type* r) const noexcept {
    const OsqTerms t = RowTerms(r);
    const auto dot =
      static_cast<float>(CodeDot(reinterpret_cast<const uint8_t*>(r)) +
                         _lay.query_offset * static_cast<int32_t>(t.sum));
    const float s = static_cast<float>(_lay.d) * t.lower * _query.lower +
                    _query.lower * t.step * t.sum +
                    t.lower * _query.step * _query.sum +
                    t.step * _query.step * dot;
    return Finish(s, _query.extra, t.extra);
  }

  std::shared_ptr<const OsqQuantizerCodebook<M>> _cb;
  const OsqQuantizerCodebook<M>* _cur;
  std::unique_ptr<OsqQuantizerCodebook<M>> _own;
  OsqLayout _lay;
  const float* _cluster = nullptr;
  float _centroid_dot = 0.f;
  float _query_norm2 = 0.f;
  OsqTerms _query;
  std::vector<int8_t> _q;
  std::vector<float> _res;
  std::vector<uint8_t> _codes;
};

template<VectorMetric M>
std::unique_ptr<QuantizerReader> OsqQuantizerCodebook<M>::MakeReader() const {
  return MakeReaderT<OsqQuantizerCodebook<M>, OsqQuantizerReader<M>>(this);
}

template<VectorMetric M>
std::shared_ptr<const QuantizerCodebook> OsqQuantizerStats<M>::MakeCodebook(
  std::span<const float> query) const {
  return MakeCodebookT<OsqQuantizerStats<M>, OsqQuantizerCodebook<M>>(this,
                                                                      query);
}

}  // namespace

std::unique_ptr<QuantizerWriter> MakeOsqWriter(VectorMetric metric, uint32_t d,
                                               uint32_t nb_bits,
                                               uint32_t query_bits) {
  const uint32_t bits = nb_bits == 0 ? kOSQDefaultBits : nb_bits;
  return MakeWriterWithMetric<OsqQuantizerWriter>(
    metric, d, bits, query_bits == 0 ? OSQDefaultQueryBits(bits) : query_bits);
}

std::shared_ptr<const QuantizerStats> MakeOsqStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> stats) {
  return MakeStatsWithMetric<OsqQuantizerStats>(metric, d, stats);
}

}  // namespace irs::quantizers
