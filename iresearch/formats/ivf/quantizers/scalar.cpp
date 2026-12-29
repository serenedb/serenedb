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

#include <limits>
#include <memory>

#include "iresearch/formats/ivf/quantizers/common.hpp"
#include "iresearch/formats/ivf/quantizers/scalar_codec.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"

namespace irs::quantizers {
namespace {

constexpr size_t kEncodeTile = kFastScanBbs;

struct Sq8Levels {
  const float* a;
  uint32_t d;
  uint32_t width;
  uint32_t query_step;
  float bias;
  const float* level_bias;
  const float* query;
};

struct Sq8LevelRows {
  const uint8_t* const* codes;
  const float* const* tails;
  uint32_t tail_stride;
  size_t n;
};

constexpr size_t kSq8LevelRows = 64;
constexpr size_t kSq8LevelRowsAhead = 8;

void Sq8FetchLines(const void* from, size_t bytes) noexcept {
  const auto first = reinterpret_cast<uintptr_t>(from) & ~uintptr_t{63};
  const auto last = reinterpret_cast<uintptr_t>(from) + bytes - 1;
  for (auto line = first; line <= last; line += 64) {
    __builtin_prefetch(reinterpret_cast<const void*>(line), 0, 3);
  }
}

void Sq8FetchLevel(const Sq8Levels& lv, const uint8_t* code,
                   uint32_t k) noexcept {
  const uint32_t b = k * lv.width;
  if (b < lv.d) {
    Sq8FetchLines(code + b, std::min(lv.d, b + lv.width) - b);
  }
}

void Sq8FetchRow(const Sq8Levels& lv, const Sq8LevelRows& rows,
                 size_t i) noexcept {
  Sq8FetchLevel(lv, rows.codes[i], 0);
  Sq8FetchLevel(lv, rows.codes[i], 1);
  Sq8FetchLines(rows.tails[i], rows.tail_stride * sizeof(float));
}

template<typename F>
IRS_FORCE_INLINE void Sq8ScoreLevelsOf(const Sq8Levels& lv,
                                       const Sq8LevelRows& rows,
                                       score_t threshold,
                                       score_t* out) noexcept {
  constexpr uint32_t kN = simd::kLanes<F>;
  const auto fma = [&](F& acc, const uint8_t* code, uint32_t o)
                     IRS_FORCE_INLINE {
                       simd::Vec<uint8_t, kN> bytes;
                       F weights;
                       std::memcpy(&bytes, code + o, sizeof bytes);
                       std::memcpy(&weights, lv.a + o, sizeof weights);
                       acc += __builtin_convertvector(bytes, F) * weights;
                     };
  F acc0[kSq8LevelRows];
  F acc1[kSq8LevelRows];
  uint8_t live[kSq8LevelRows];
  for (size_t i = 0; i < rows.n; ++i) {
    acc0[i] = F{};
    acc1[i] = F{};
    live[i] = static_cast<uint8_t>(i);
  }
  for (size_t i = 0; i < std::min(rows.n, kSq8LevelRowsAhead); ++i) {
    Sq8FetchRow(lv, rows, i);
  }
  size_t alive = rows.n;
  for (uint32_t k = 0, b = 0; alive != 0; ++k) {
    const uint32_t end = std::min(lv.d, b + lv.width);
    size_t kept = 0;
    for (size_t j = 0; j < alive; ++j) {
      if (k == 0 && j + kSq8LevelRowsAhead < alive) {
        Sq8FetchRow(lv, rows, j + kSq8LevelRowsAhead);
      }
      const auto i = live[j];
      const uint8_t* code = rows.codes[i];
      F a0 = acc0[i];
      F a1 = acc1[i];
      uint32_t o = b;
      for (; o + 2 * kN <= end; o += 2 * kN) {
        fma(a0, code, o);
        fma(a1, code, o + kN);
      }
      if (o + kN <= end) {
        fma(a0, code, o);
        o += kN;
      }
      float dot = simd::ReduceAdd(a0 + a1);
      for (; o < end; ++o) {
        dot += lv.a[o] * static_cast<float>(code[o]);
      }
      if (end == lv.d) {
        out[i] = lv.bias + dot;
        continue;
      }
      if (dot + lv.level_bias[k + 1] +
            lv.query[end / lv.query_step] * rows.tails[i][k] <
          threshold) {
        out[i] = std::numeric_limits<score_t>::lowest();
        continue;
      }
      Sq8FetchLevel(lv, code, k + 2);
      acc0[i] = a0;
      acc1[i] = a1;
      live[kept++] = i;
    }
    alive = kept;
    b = end;
  }
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 void Sq8ScoreLevels512(const Sq8Levels& lv,
                                         const Sq8LevelRows& rows,
                                         score_t threshold,
                                         score_t* out) noexcept {
  Sq8ScoreLevelsOf<simd::F32x16>(lv, rows, threshold, out);
}
#endif

void Sq8ScoreLevels(const Sq8Levels& lv, const Sq8LevelRows& rows,
                    score_t threshold, score_t* out) noexcept {
  Sq8ScoreLevelsOf<simd::F32x8>(lv, rows, threshold, out);
}

class ScalarQuantizerWriter final : public QuantizerWriter {
 public:
  ScalarQuantizerWriter(uint32_t d, VectorQuantization quant)
    : _d{d},
      _quant{quant},
      _sq{d, quant},
      _vmin(d, std::numeric_limits<float>::max()),
      _vmax(d, std::numeric_limits<float>::lowest()) {
    _sq.trained.assign(TrainedSize(_quant, _d), 0.f);
  }

  static size_t TrainedSize(VectorQuantization quant, uint32_t d) noexcept {
    if (IsHalfFloat(quant)) {
      return 0;
    }
    return IsUniformScalar(quant) ? 2 : 2 * static_cast<size_t>(d);
  }

  size_t TrainSamples(size_t /*rows*/) const noexcept final {
    return IsHalfFloat(_quant) ? 0 : kTrainStreaming;
  }

  void Train(const float* vecs, size_t n) final {
    if (n == 0 || IsHalfFloat(_quant)) {
      return;
    }
    for (size_t i = 0; i < n; ++i) {
      const float* v = vecs + i * _d;
      for (uint32_t j = 0; j < _d; ++j) {
        _vmin[j] = std::min(_vmin[j], v[j]);
        _vmax[j] = std::max(_vmax[j], v[j]);
      }
    }
    if (IsUniformScalar(_quant)) {
      const float lo = *absl::c_min_element(_vmin);
      const float hi = *absl::c_max_element(_vmax);
      _sq.trained[0] = lo;
      _sq.trained[1] = hi - lo;
      return;
    }
    for (uint32_t j = 0; j < _d; ++j) {
      _sq.trained[j] = _vmin[j];
      _sq.trained[_d + j] = _vmax[j] - _vmin[j];
    }
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1,
            .record_size = static_cast<uint32_t>(_sq.code_size)};
  }

  void Encode(duckdb::WriteStream& out, const float* vecs, size_t n) final {
    if (_codes.empty()) {
      _codes.resize(kEncodeTile * _sq.code_size);
    }
    for (size_t off = 0; off < n; off += kEncodeTile) {
      const size_t count = std::min(kEncodeTile, n - off);
      EncodeScalar(_sq, vecs + off * _d, _codes.data(), count);
      out.WriteData(_codes.data(), count * _sq.code_size);
    }
  }

  bool EncodeInto(byte_type* dst, const float* vecs, size_t n) final {
    EncodeScalar(_sq, vecs, dst, n);
    return true;
  }

  void Finish(duckdb::WriteStream& /*out*/) final {}

  void Serialize(duckdb::WriteStream& out) const final {
    const auto bytes = FloatSpan(_sq.trained);
    out.Write<uint64_t>(bytes.size());
    if (!bytes.empty()) {
      out.WriteData(bytes.data(), bytes.size());
    }
  }

  VectorQuantization Kind() const noexcept final { return _quant; }

 private:
  uint32_t _d;
  VectorQuantization _quant;
  ScalarCodec _sq;
  std::vector<float> _vmin;
  std::vector<float> _vmax;
  std::vector<uint8_t> _codes;
};

class ScalarQuantizerCodeBound final : public QuantizerCodeBound {
 public:
  ScalarQuantizerCodeBound(const ScalarCodec& sq, std::span<const float> query,
                           VectorMetric metric)
    : _l2{metric == VectorMetric::L2Sqr} {
    TrainScalar(sq, query.data(), _l2, false, _weights);
    const size_t d = sq.d;
    const bool uniform = sq.quant == VectorQuantization::USQ8;
    const float* vmin = sq.trained.data();
    const float* vdiff = sq.trained.data() + (uniform ? 1 : d);
    const size_t stride = uniform ? 0 : 1;
    double coded = std::abs(static_cast<double>(_weights.bias));
    double stored = 0;
    double error = 0;
    double radius = 0;
    for (size_t i = 0; i < d; ++i) {
      const double lo = vmin[i * stride];
      const double span = vdiff[i * stride];
      const double half = span / 510 + 3 * kUnit * span;
      coded += 255 * std::abs(static_cast<double>(_weights.a[i]));
      if (_l2) {
        coded += span * span;
        radius += half * half;
      } else {
        const double q = std::abs(static_cast<double>(query[i]));
        stored += q * (std::max(std::abs(lo), std::abs(lo + span)) + half);
        error += q * half;
      }
    }
    if (_l2) {
      _round = Gamma(d + 4) * coded;
      _radius = std::sqrt(radius);
      _relative = Gamma(d + 4);
      return;
    }
    _margin = error + Gamma(d + 4) * coded + Gamma(d + 2) * stored;
    if (metric == VectorMetric::Cosine) {
      _margin += 2 * Gamma(d + 4) * stored + 3 * Gamma(2 * d + 8);
    }
  }

  void Score(const byte_type* base, uint32_t record_size,
             std::span<const uint32_t> ids, score_t* out) const final {
    const auto* weights = &_weights;
    ScoreScalar({&weights, 1},
                {.base = base, .stride = record_size, .ids = ids.data()},
                ids.size(), out, ids.size());
  }

  void Bounds(std::span<const score_t> scores, score_t* lower,
              score_t* upper) const noexcept final {
    for (size_t i = 0; i < scores.size(); ++i) {
      const double s = scores[i];
      if (std::isnan(s)) {
        lower[i] = -std::numeric_limits<score_t>::infinity();
        upper[i] = std::numeric_limits<score_t>::infinity();
        continue;
      }
      if (!_l2) {
        lower[i] = Down(s - _margin);
        upper[i] = Up(s + _margin);
        continue;
      }
      const double near =
        std::max(0.0, std::sqrt(std::max(0.0, -s - _round)) - _radius);
      const double far = std::sqrt(std::max(0.0, -s + _round)) + _radius;
      lower[i] = Down(-(far * far) * (1 + _relative));
      upper[i] = Up(-(near * near) * (1 - _relative));
    }
  }

 private:
  static constexpr double kUnit = std::numeric_limits<float>::epsilon() / 2;

  static double Gamma(size_t n) noexcept {
    const double nu = static_cast<double>(n) * kUnit;
    return nu / (1 - nu);
  }

  static score_t Down(double v) noexcept {
    return std::nextafter(static_cast<score_t>(v),
                          -std::numeric_limits<score_t>::infinity());
  }

  static score_t Up(double v) noexcept {
    return std::nextafter(static_cast<score_t>(v),
                          std::numeric_limits<score_t>::infinity());
  }

  ScalarWeights _weights;
  double _margin = 0;
  double _round = 0;
  double _radius = 0;
  double _relative = 0;
  bool _l2;
};

template<VectorMetric M>
class ScalarQuantizerStats final : public QuantizerStats {
 public:
  ScalarQuantizerStats(uint32_t d, VectorQuantization quant,
                       std::span<const byte_type> stats)
    : _sq{d, quant}, _quant{quant} {
    _sq.trained.assign(ScalarQuantizerWriter::TrainedSize(quant, d), 0.f);
    const size_t want = _sq.trained.size() * sizeof(float);
    SDB_ASSERT(stats.size() >= want);
    if (want != 0) {
      std::memcpy(_sq.trained.data(), stats.data(), want);
    }
  }

  VectorQuantization Kind() const noexcept final { return _quant; }

  std::shared_ptr<const QuantizerCodebook> MakeCodebook(
    std::span<const float> query) const final;

  std::shared_ptr<const QuantizerCodeBound> MakeCodeBound(
    std::span<const float> query, VectorMetric metric) const final {
    if ((_quant != VectorQuantization::SQ8 &&
         _quant != VectorQuantization::USQ8) ||
        _sq.code_size != _sq.d || query.size() != _sq.d ||
        (metric != VectorMetric::L2Sqr &&
         metric != VectorMetric::InnerProduct &&
         metric != VectorMetric::Cosine)) {
      return nullptr;
    }
    return std::make_shared<const ScalarQuantizerCodeBound>(_sq, query, metric);
  }

  const ScalarCodec& Sq() const noexcept { return _sq; }

 private:
  ScalarCodec _sq;
  VectorQuantization _quant;
};

template<VectorMetric M>
struct ScalarQuery : util::Noncopyable {
  ScalarQuery(const ScalarCodec& sq, std::span<const float> query,
              bool integer) {
    Rekey(sq, query, integer);
  }

  void Rekey(const ScalarCodec& sq, std::span<const float> query,
             bool integer) {
    SDB_ASSERT(query.size() == sq.d);
    values.assign(query.begin(), query.end());
    TrainScalar(sq, values.data(), M == VectorMetric::L2Sqr, integer, weights);
    PrepareErrors(sq);
  }

  std::vector<float> values;
  ScalarWeights weights;
  float error_unit = 0.f;

 private:
  void PrepareErrors(const ScalarCodec& sq) {
    if (sq.quant == VectorQuantization::FP16 ||
        sq.quant == VectorQuantization::BF16) {
      return;
    }
    const size_t d = sq.d;
    const bool uniform = sq.quant == VectorQuantization::USQ8 ||
                         sq.quant == VectorQuantization::USQ4;
    const bool wide = sq.quant == VectorQuantization::SQ8 ||
                      sq.quant == VectorQuantization::USQ8;
    const double levels = wide ? 255.0 : 15.0;
    const float* vdiff = sq.trained.data() + (uniform ? 1 : d);
    double steps = 0;
    double weighted = 0;
    for (size_t j = 0; j < d; ++j) {
      const double step = vdiff[uniform ? 0 : j] / levels;
      steps += step * step;
      weighted += double{values[j]} * values[j] * step * step;
    }
    if constexpr (M == VectorMetric::L2Sqr) {
      error_unit = static_cast<float>(steps / (3.0 * static_cast<double>(d)));
      return;
    }
    double var = weighted / 12.0;
    if (const double unit = uniform ? vdiff[0] / 255.0 : 1.0;
        IntIp(weights) && unit > 0) {
      const double t = weights.int_dot_scale / unit;
      const double mid = weights.int_sum_scale / unit;
      double rounding = 0;
      for (size_t j = 0; j < d; ++j) {
        const double src = uniform ? double{values[j]} : double{weights.a[j]};
        const double e = weights.uq[j] * t + mid - src;
        rounding += e * e;
      }
      var += unit * unit * (255.0 * 255.0 / 3.0) * rounding;
    }
    error_unit = static_cast<float>(std::sqrt(var));
  }
};

template<VectorMetric M>
class ScalarQuantizerCodebook final : public QuantizerCodebook {
 public:
  ScalarQuantizerCodebook(std::shared_ptr<const ScalarQuantizerStats<M>> stats,
                          std::span<const float> query)
    : _stats{std::move(stats)}, _query{_stats->Sq(), query, true} {}

  std::unique_ptr<QuantizerReader> MakeReader() const final;

  const ScalarCodec& Sq() const noexcept { return _stats->Sq(); }
  const ScalarQuery<M>& Query() const noexcept { return _query; }

 private:
  std::shared_ptr<const ScalarQuantizerStats<M>> _stats;
  ScalarQuery<M> _query;
};

template<VectorMetric M>
class ScalarQuantizerReader final : public QuantizerReader {
 public:
  explicit ScalarQuantizerReader(
    std::shared_ptr<const ScalarQuantizerCodebook<M>> cb)
    : _cb{std::move(cb)}, _query{&_cb->Query()} {}

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {.group_size = 1,
            .record_size = static_cast<uint32_t>(_cb->Sq().code_size)};
  }

  void StartCluster(const float* /*centroid*/) final {}

  void StartBlocks(std::span<QuantizerReader* const> readers) final {
    _peers.clear();
    for (const auto* reader : readers) {
      _peers.push_back(
        &static_cast<const ScalarQuantizerReader&>(*reader)._query->weights);
    }
  }

  void ComputeBlocks(std::span<QuantizerReader* const> readers,
                     std::span<const byte_type> block,
                     std::span<const score_t> /*thresholds*/, score_t* out,
                     size_t stride) final {
    SDB_ASSERT(readers.size() == _peers.size());
    ScoreRows(_peers, block, out, stride);
  }

  void ComputeBlock(std::span<const byte_type> block, score_t /*threshold*/,
                    score_t* out) final {
    const auto* weights = &_query->weights;
    ScoreRows({&weights, 1}, block, out, block.size());
  }

  void ComputeGathered(const byte_type* base, uint32_t record_size,
                       std::span<const uint32_t> ids, score_t /*threshold*/,
                       score_t* out) final {
    const auto* weights = &_query->weights;
    ScoreScalar({&weights, 1},
                {.base = base, .stride = record_size, .ids = ids.data()},
                ids.size(), out, ids.size());
  }

  bool ComputeGatheredBounded(const byte_type* base, uint32_t record_size,
                              std::span<const uint32_t> ids,
                              const QuantizerLevelBound& bound,
                              score_t threshold, score_t* out) final {
    if constexpr (M != VectorMetric::InnerProduct) {
      return false;
    }
    const auto& sq = _cb->Sq();
    if (sq.quant != VectorQuantization::SQ8 || bound.width == 0 ||
        bound.width % 32 != 0 || bound.query_step == 0 ||
        bound.width % bound.query_step != 0 || !bound.rows) {
      return false;
    }
    const auto d = static_cast<uint32_t>(sq.d);
    const uint32_t levels = (d + bound.width - 1) / bound.width;
    if (_level_bias.size() != levels) {
      const float* vmin = sq.trained.data();
      const float* vdiff = sq.trained.data() + d;
      const auto& q = _query->values;
      _level_bias.assign(levels, 0.f);
      double acc = 0;
      for (uint32_t j = 0; j < d; ++j) {
        if (j % bound.width == 0) {
          _level_bias[j / bound.width] = static_cast<float>(acc);
        }
        acc += double{q[j]} * (vmin[j] + 0.5f * (vdiff[j] / 255.f));
      }
    }
    const Sq8Levels lv{.a = _query->weights.a.data(),
                       .d = d,
                       .width = bound.width,
                       .query_step = bound.query_step,
                       .bias = _query->weights.bias,
                       .level_bias = _level_bias.data(),
                       .query = bound.query.data()};
#if defined(__x86_64__)
    const bool wide = HasAvx512Vnni();
#endif
    const uint8_t* codes[kSq8LevelRows];
    const float* tails[kSq8LevelRows];
    for (size_t first = 0; first < ids.size(); first += kSq8LevelRows) {
      const size_t n = std::min(kSq8LevelRows, ids.size() - first);
      for (size_t i = 0; i < n; ++i) {
        const auto id = static_cast<size_t>(ids[first + i]);
        codes[i] = reinterpret_cast<const uint8_t*>(base) + id * record_size;
        tails[i] = bound.rows + id * bound.row_stride;
      }
      const Sq8LevelRows rows{.codes = codes,
                              .tails = tails,
                              .tail_stride = bound.row_stride,
                              .n = n};
#if defined(__x86_64__)
      if (wide) {
        Sq8ScoreLevels512(lv, rows, threshold, out + first);
        continue;
      }
#endif
      Sq8ScoreLevels(lv, rows, threshold, out + first);
    }
    return true;
  }

  bool Decode(const byte_type* code, float* out) const final {
    DecodeScalar(_cb->Sq(), code, out);
    return true;
  }

  void ScoreErrors(const byte_type* base, uint32_t record_size,
                   std::span<const uint32_t> ids, std::span<score_t> scores,
                   score_t* errors) final {
    Errors(
      [&](size_t i) {
        return base + static_cast<size_t>(ids[i]) * record_size;
      },
      scores.first(ids.size()), errors);
  }

  void BlockErrors(std::span<const byte_type> block, std::span<score_t> scores,
                   score_t* errors) final {
    const size_t cs = _cb->Sq().code_size;
    Errors([&](size_t i) { return block.data() + i * cs; }, scores, errors);
  }

  bool SetQuery(std::span<const float> query) final {
    if (!_own) {
      _own = std::make_unique<ScalarQuery<M>>(_cb->Sq(), query, false);
      _query = _own.get();
    } else {
      _own->Rekey(_cb->Sq(), query, false);
    }
    _level_bias.clear();
    return true;
  }

 private:
  template<typename Row>
  void Errors(Row row, std::span<score_t> scores, score_t* errors) {
    const auto& sq = _cb->Sq();
    const size_t d = sq.d;
    const size_t n = scores.size();
    if (sq.quant == VectorQuantization::FP16 ||
        sq.quant == VectorQuantization::BF16) {
      const double unit =
        sq.quant == VectorQuantization::FP16 ? 0x1p-11 : 0x1p-8;
      const auto* query = _query->values.data();
      _decoded.resize(d);
      for (size_t i = 0; i < n; ++i) {
        DecodeScalar(sq, row(i), _decoded.data());
        double var = 0;
        for (size_t j = 0; j < d; ++j) {
          const double x = _decoded[j];
          const double w =
            M == VectorMetric::L2Sqr ? 2.0 * (query[j] - x) : double{query[j]};
          var += w * w * x * x;
        }
        errors[i] = static_cast<score_t>(unit * std::sqrt(var / 3.0));
      }
      return;
    }
    const auto error_unit = _query->error_unit;
    if constexpr (M == VectorMetric::L2Sqr) {
      for (size_t i = 0; i < n; ++i) {
        errors[i] = std::sqrt(std::max(0.f, -scores[i]) * error_unit);
      }
    } else {
      std::fill_n(errors, n, error_unit);
    }
  }

  void ScoreRows(std::span<const ScalarWeights* const> queries,
                 std::span<const byte_type> block, score_t* out,
                 size_t stride) const {
    const size_t cs = _cb->Sq().code_size;
    SDB_ASSERT(block.size() % cs == 0);
    ScoreScalar(queries, {.base = block.data(), .stride = cs},
                block.size() / cs, out, stride);
  }

  std::shared_ptr<const ScalarQuantizerCodebook<M>> _cb;
  const ScalarQuery<M>* _query;
  std::unique_ptr<ScalarQuery<M>> _own;
  std::vector<const ScalarWeights*> _peers;
  std::vector<float> _level_bias;
  std::vector<float> _decoded;
};

template<VectorMetric M>
std::unique_ptr<QuantizerReader> ScalarQuantizerCodebook<M>::MakeReader()
  const {
  return MakeReaderT<ScalarQuantizerCodebook<M>, ScalarQuantizerReader<M>>(
    this);
}

template<VectorMetric M>
std::shared_ptr<const QuantizerCodebook> ScalarQuantizerStats<M>::MakeCodebook(
  std::span<const float> query) const {
  return MakeCodebookT<ScalarQuantizerStats<M>, ScalarQuantizerCodebook<M>>(
    this, query);
}

}  // namespace

std::unique_ptr<QuantizerWriter> MakeScalarWriter(uint32_t d,
                                                  VectorQuantization quant) {
  return std::make_unique<ScalarQuantizerWriter>(d, quant);
}

std::shared_ptr<const QuantizerStats> MakeScalarStats(
  VectorMetric metric, uint32_t d, VectorQuantization quant,
  std::span<const byte_type> stats) {
  return MakeStatsWithMetric<ScalarQuantizerStats>(metric, d, quant, stats);
}

}  // namespace irs::quantizers
