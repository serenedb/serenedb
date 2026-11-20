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
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>

#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/vector/size.hpp"
#ifdef SDB_IVF_BUILD_CUDA
#include "iresearch/formats/ivf/ivf_cuda.hpp"
#endif
#include "iresearch/formats/ivf/quantizers/common.hpp"
#include "iresearch/formats/vector_distance.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::quantizers {
namespace {

constexpr uint32_t kPanoramaLevelWidth = 32;
constexpr size_t kPanoramaBatch = 1024;

constexpr size_t kPcaMinRows = 1024;
constexpr size_t kPcaTrainRows = 4096;

struct PanoramaStatsHeader {
  uint32_t n_levels;
  uint32_t d;
};

constexpr uint32_t PanoramaLevels(uint32_t d) noexcept {
  return (d + kPanoramaLevelWidth - 1) / kPanoramaLevelWidth;
}

constexpr uint32_t PanoramaRecordSize(uint32_t d, uint32_t n_levels) noexcept {
  return (d + (n_levels != 0 ? n_levels + 1 : 0)) *
         static_cast<uint32_t>(sizeof(float));
}

struct PanoramaLayout {
  PanoramaLayout(size_t d, size_t levels, size_t batch)
    : d{d},
      code_size{d * sizeof(float)},
      n_levels{levels},
      level_width_floats{(d + levels - 1) / levels},
      level_width{level_width_floats * sizeof(float)},
      batch_size{batch} {
    size_t real = d / level_width_floats;
    if (d > real * level_width_floats) {
      ++real;
    }
    n_levels = real;
  }

  size_t d;
  size_t code_size;
  size_t n_levels;
  size_t level_width_floats;
  size_t level_width;
  size_t batch_size;
};

PanoramaLayout MakePanorama(uint32_t d, size_t batch_size) {
  return {d, PanoramaLevels(d), batch_size};
}

template<typename Offset>
void CumulativeNorms(const PanoramaLayout& p, const float* vector, float* out,
                     Offset&& offset) {
  float sum = 0.0f;
  for (int level = static_cast<int>(p.n_levels) - 1; level >= 0; level--) {
    const size_t start = level * p.level_width_floats;
    const size_t end = std::min((level + 1) * p.level_width_floats, p.d);
    for (size_t j = start; j < end; j++) {
      sum += vector[j] * vector[j];
    }
    out[offset(level)] = std::sqrt(sum);
  }
  out[offset(p.n_levels)] = 0.0f;
}

void PanoramaCumulativeSums(const PanoramaLayout& p, float* cums, size_t n,
                            const float* vectors) {
  for (size_t entry = 0; entry < n; entry++) {
    const size_t batch_no = entry / p.batch_size;
    const size_t pos = entry % p.batch_size;
    const size_t base = batch_no * p.batch_size * (p.n_levels + 1);
    CumulativeNorms(p, vectors + entry * p.d, cums, [&](size_t level) {
      return base + level * p.batch_size + pos;
    });
  }
}

void PanoramaLevelLayout(const PanoramaLayout& p, uint8_t* codes, size_t n,
                         const uint8_t* code) {
  for (size_t entry = 0; entry < n; entry++) {
    const size_t batch_no = entry / p.batch_size;
    const size_t pos = entry % p.batch_size;
    const size_t batch_offset = batch_no * p.batch_size * p.code_size;
    for (size_t level = 0; level < p.n_levels; level++) {
      const size_t level_offset = level * p.level_width * p.batch_size;
      const size_t start = level * p.level_width;
      const size_t width = std::min(p.level_width, p.code_size - start);
      std::memcpy(codes + batch_offset + level_offset + pos * width,
                  code + entry * p.code_size + start, width);
    }
  }
}

#pragma float_control(precise, off, push)

template<bool kAllActive, size_t kWidth>
IRS_FORCE_INLINE void LevelDots(const float* IRS_RESTRICT query,
                                const float* IRS_RESTRICT storage,
                                const uint32_t* active, size_t num_active,
                                size_t level_width,
                                float* IRS_RESTRICT dots) noexcept {
  const size_t width = kWidth > 0 ? kWidth : level_width;
  size_t i = 0;
  for (; i + 4 <= num_active; i += 4) {
    const float* y0 = storage + (kAllActive ? (i + 0) : active[i + 0]) * width;
    const float* y1 = storage + (kAllActive ? (i + 1) : active[i + 1]) * width;
    const float* y2 = storage + (kAllActive ? (i + 2) : active[i + 2]) * width;
    const float* y3 = storage + (kAllActive ? (i + 3) : active[i + 3]) * width;
    float dp0 = 0;
    float dp1 = 0;
    float dp2 = 0;
    float dp3 = 0;
#pragma clang loop vectorize(enable) interleave(enable)
    for (size_t j = 0; j < width; j++) {
      const float q = query[j];
      dp0 += q * y0[j];
      dp1 += q * y1[j];
      dp2 += q * y2[j];
      dp3 += q * y3[j];
    }
    dots[i + 0] = dp0;
    dots[i + 1] = dp1;
    dots[i + 2] = dp2;
    dots[i + 3] = dp3;
  }
  for (; i < num_active; i++) {
    const float* yj = storage + (kAllActive ? i : active[i]) * width;
    float dp = 0;
#pragma clang loop vectorize(enable) interleave(enable)
    for (size_t j = 0; j < width; j++) {
      dp += query[j] * yj[j];
    }
    dots[i] = dp;
  }
}

template<bool kAllActive, VectorMetric M>
IRS_FORCE_INLINE void Prune(float* IRS_RESTRICT exact,
                            const float* IRS_RESTRICT dots,
                            const float* IRS_RESTRICT level_cums,
                            uint8_t* IRS_RESTRICT byteset,
                            const uint32_t* IRS_RESTRICT active,
                            uint32_t num_active, float query_cum_norm,
                            float threshold) noexcept {
#pragma clang loop vectorize(assume_safety) interleave(enable)
  for (uint32_t i = 0; i < num_active; i++) {
    const uint32_t idx = kAllActive ? i : active[i];
    if constexpr (M != VectorMetric::L2Sqr) {
      exact[idx] += dots[i];
    } else {
      exact[idx] -= 2.0f * dots[i];
    }
    const float cum_sum = level_cums[idx];
    float bound;
    if constexpr (M != VectorMetric::L2Sqr) {
      bound = -cum_sum * query_cum_norm;
    } else {
      bound = 2.0f * cum_sum * query_cum_norm;
    }
    const float lower_bound = exact[idx] - bound;
    if constexpr (M == VectorMetric::L2Sqr) {
      byteset[i] = (threshold > lower_bound) ? 1 : 0;
    } else {
      byteset[i] = (threshold < lower_bound) ? 1 : 0;
    }
  }
}

#pragma float_control(pop)

size_t CompactActive(uint32_t* active, const uint8_t* IRS_RESTRICT byteset,
                     size_t num_active) noexcept {
  size_t next = 0;
  for (size_t i = 0; i < num_active; i++) {
    active[next] = active[i];
    next += byteset[i] ? 1 : 0;
  }
  return next;
}

template<size_t kLo, typename F>
IRS_FORCE_INLINE void ResolveLevelWidth(size_t width, F&& f) {
  if constexpr (kLo > kPanoramaLevelWidth) {
    f.template operator()<0>();
  } else {
    if (width == kLo) {
      f.template operator()<kLo>();
      return;
    }
    ResolveLevelWidth<kLo + 8>(width, std::forward<F>(f));
  }
}

template<VectorMetric M>
size_t PanoramaFilter(const PanoramaLayout& p, const uint8_t* codes,
                      const float* cums, const float* query,
                      const float* query_cums, size_t len,
                      std::span<uint32_t> active, std::span<uint8_t> byteset,
                      std::span<float> exact, std::span<float> dots,
                      float threshold) {
  const size_t count = std::min(len, p.batch_size);
  const float* level_cums = cums + p.batch_size;
  const float q_norm = query_cums[0] * query_cums[0];
  size_t num_active = 0;
  for (size_t i = 0; i < count; i++) {
    active[num_active] = static_cast<uint32_t>(i);
    const float cum_sum = cums[i];
    if constexpr (M != VectorMetric::L2Sqr) {
      exact[i] = 0.0f;
    } else {
      exact[i] = cum_sum * cum_sum + q_norm;
    }
    num_active += 1;
  }
  const bool first_full = num_active == count;
  for (size_t level = 0; level < p.n_levels && num_active > 0; level++) {
    const float query_cum_norm = query_cums[level + 1];
    const auto* storage = reinterpret_cast<const float*>(
      codes + level * p.level_width * p.batch_size);
    const float* query_level = query + level * p.level_width_floats;
    const size_t width =
      std::min(p.level_width_floats, p.d - level * p.level_width_floats);
    const auto run = [&]<bool kAllActive> {
      ResolveLevelWidth<8>(width, [&]<size_t kWidth> {
        LevelDots<kAllActive, kWidth>(query_level, storage, active.data(),
                                      num_active, width, dots.data());
      });
      Prune<kAllActive, M>(
        exact.data(), dots.data(), level_cums, byteset.data(), active.data(),
        static_cast<uint32_t>(num_active), query_cum_norm, threshold);
      return CompactActive(active.data(), byteset.data(), num_active);
    };
    num_active = level == 0 && first_full ? run.template operator()<true>()
                                          : run.template operator()<false>();
    level_cums += p.batch_size;
  }
  return num_active;
}

class PanoramaQuantizerWriter final : public QuantizerWriter {
 public:
  PanoramaQuantizerWriter(uint32_t d, VectorMetric metric)
    : _d{d}, _metric{metric} {}

  size_t TrainSamples(size_t rows) const noexcept final {
    if (!PanoramaApplies(_metric, _d) ||
        rows < std::max<size_t>(kPcaMinRows, size_t{8} * _d)) {
      return 0;
    }
    return std::max<size_t>(kPcaTrainRows, size_t{8} * _d);
  }

  void Train(const float* vecs, size_t n) final {
    if (!PanoramaApplies(_metric, _d) || n < _d) {
      return;
    }
    _rotation = TrainPcaRotation(vecs, n, _d);
    SDB_ASSERT(!_rotation.empty());
#ifdef SDB_IVF_BUILD_CUDA
    static const bool cuda = std::getenv("SDB_IVF_PCA_CUDA") != nullptr;
    if (cuda && _metric == VectorMetric::InnerProduct) {
      _cuda_pca = std::make_unique<IvfCudaPca>(
        static_cast<int32_t>(_d), STANDARD_VECTOR_SIZE, _rotation.data());
    }
#endif
    _pano = MakePanorama(_d, kPanoramaBatch);
    SDB_ASSERT(_pano->n_levels == PanoramaLevels(_d));
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {
      .group_size =
        _pano ? static_cast<uint32_t>(_pano->batch_size) : uint32_t{1},
      .record_size = PanoramaRecordSize(_d, _pano ? PanoramaLevels(_d) : 0),
      .alignment = alignof(float),
    };
  }

  void Encode(duckdb::WriteStream& out, const float* vecs, size_t n) final {
    if (n == 0) {
      return;
    }
    if (!_pano) {
      out.WriteData(reinterpret_cast<const byte_type*>(vecs),
                    n * size_t{_d} * sizeof(float));
      return;
    }
    const float* transformed = nullptr;
#ifdef SDB_IVF_BUILD_CUDA
    if (_cuda_pca) {
      _cuda_output.resize(n * size_t{_d});
      for (size_t off = 0; off < n;) {
        const auto take = std::min<size_t>(STANDARD_VECTOR_SIZE, n - off);
        _cuda_pca->Apply(static_cast<int32_t>(take), vecs + off * _d,
                         _cuda_output.data() + off * _d);
        off += take;
      }
      transformed = _cuda_output.data();
    }
#endif
    const size_t batch = _pano->batch_size;
    if (_stage.empty()) {
      _stage.resize(batch * size_t{_d});
    }
    for (size_t off = 0; off < n;) {
      const size_t take = std::min(batch - _pending, n - off);
      float* destination = _stage.data() + _pending * size_t{_d};
      if (transformed) {
        std::copy_n(transformed + off * _d, take * size_t{_d}, destination);
      } else {
        ApplyRotation(_rotation.data(), _d, take, vecs + off * _d, destination);
      }
      _pending += take;
      off += take;
      if (_pending == batch) {
        WriteBatch(out, _stage.data(), batch);
        _pending = 0;
      }
    }
  }

  void Finish(duckdb::WriteStream& out) final {
    if (_pending == 0) {
      return;
    }
    const size_t batch = _pano->batch_size;
    std::fill(_stage.begin() + _pending * size_t{_d}, _stage.end(), 0.f);
    WriteBatch(out, _stage.data(), batch);
    _pending = 0;
  }

  uint32_t PendingLanes() const noexcept final {
    return static_cast<uint32_t>(_pending);
  }

  void Serialize(duckdb::WriteStream& out) const final {
    if (!_pano) {
      out.Write<uint64_t>(0);
      return;
    }
    const auto a = FloatSpan(_rotation);
    out.Write<uint64_t>(sizeof(PanoramaStatsHeader) + a.size());
    out.Write(PanoramaStatsHeader{PanoramaLevels(_d), _d});
    out.WriteData(a.data(), a.size());
  }

  VectorQuantization Kind() const noexcept final {
    return VectorQuantization::None;
  }

 private:
  void WriteBatch(duckdb::WriteStream& out, const float* src, size_t count) {
    const auto pano = MakePanorama(_d, count);
    _cums.assign(count * (pano.n_levels + 1), 0.f);
    _codes.resize(count * size_t{_d});
    PanoramaCumulativeSums(pano, _cums.data(), count, src);
    PanoramaLevelLayout(pano, reinterpret_cast<uint8_t*>(_codes.data()), count,
                        reinterpret_cast<const uint8_t*>(src));
    out.WriteData(reinterpret_cast<const byte_type*>(_cums.data()),
                  _cums.size() * sizeof(float));
    out.WriteData(reinterpret_cast<const byte_type*>(_codes.data()),
                  _codes.size() * sizeof(float));
  }

  uint32_t _d;
  VectorMetric _metric;
  std::vector<float> _rotation;
  std::optional<PanoramaLayout> _pano;
  size_t _pending = 0;
  std::vector<float> _stage;
  std::vector<float> _cums;
  std::vector<float> _codes;
#ifdef SDB_IVF_BUILD_CUDA
  std::unique_ptr<IvfCudaPca> _cuda_pca;
  std::vector<float> _cuda_output;
#endif
};

template<VectorMetric M>
class PanoramaQuantizerStats final : public QuantizerStats {
 public:
  PanoramaQuantizerStats(uint32_t d, std::span<const byte_type> stats) : _d{d} {
    const size_t want = size_t{d} * d * sizeof(float);
    if (M == VectorMetric::L1 ||
        stats.size() < sizeof(PanoramaStatsHeader) + want) {
      return;
    }
    const auto header = ReadPodHeader<PanoramaStatsHeader>(stats);
    if (header.n_levels != PanoramaLevels(d) || header.d != d) {
      return;
    }
    _rotation = stats.data() + sizeof(PanoramaStatsHeader);
    _levels = header.n_levels;
  }

  VectorQuantization Kind() const noexcept final {
    return VectorQuantization::None;
  }

  std::shared_ptr<const QuantizerCodebook> MakeCodebook(
    std::span<const float> query) const final;

  uint32_t Dim() const noexcept { return _d; }
  uint32_t Levels() const noexcept { return _levels; }
  const byte_type* Rotation() const noexcept { return _rotation; }

 private:
  uint32_t _d;
  uint32_t _levels = 0;
  const byte_type* _rotation = nullptr;
};

template<VectorMetric M>
class PanoramaQuantizerCodebook final : public QuantizerCodebook {
 public:
  PanoramaQuantizerCodebook(
    std::shared_ptr<const PanoramaQuantizerStats<M>> stats,
    std::span<const float> query)
    : _stats{std::move(stats)}, _levels{_stats->Levels()} {
    const auto d = _stats->Dim();
    SDB_ASSERT(query.size() == d);
    if (_levels == 0) {
      _query.assign(query.begin(), query.end());
      return;
    }
    if constexpr (M != VectorMetric::L1) {
      _query.resize(d);
      RotateVector(reinterpret_cast<const float*>(_stats->Rotation()),
                   query.data(), _query.data(), d);
      _pano = MakePanorama(d, kPanoramaBatch);
      _cums.resize(_levels + 1);
      CumulativeNorms(*_pano, _query.data(), _cums.data(),
                      [](size_t level) { return level; });
    }
  }

  std::unique_ptr<QuantizerReader> MakeReader() const final;

  uint32_t Dim() const noexcept { return _stats->Dim(); }
  uint32_t Levels() const noexcept { return _levels; }
  const byte_type* Query() const noexcept {
    return reinterpret_cast<const byte_type*>(_query.data());
  }
  const float* QueryData() const noexcept { return _query.data(); }
  const float* QueryCums() const noexcept { return _cums.data(); }
  const PanoramaLayout& Panorama() const noexcept {
    SDB_ASSERT(_pano);
    return *_pano;
  }

 private:
  std::shared_ptr<const PanoramaQuantizerStats<M>> _stats;
  uint32_t _levels;
  std::vector<float> _query;
  std::vector<float> _cums;
  std::optional<PanoramaLayout> _pano;
};

template<VectorMetric M>
class PanoramaQuantizerReader final : public QuantizerReader {
 public:
  explicit PanoramaQuantizerReader(
    std::shared_ptr<const PanoramaQuantizerCodebook<M>> cb)
    : _cb{std::move(cb)},
      _d{_cb->Dim()},
      _levels{_cb->Levels()},
      _record_size{PanoramaRecordSize(_d, _levels)} {
    if (_levels == 0) {
      return;
    }
    _group_size = static_cast<uint32_t>(kPanoramaBatch);
    _active.resize(kPanoramaBatch);
    _byteset.resize(kPanoramaBatch);
    _exact.resize(kPanoramaBatch);
    _dots.resize(kPanoramaBatch);
  }

  PayloadBlockSetting BlockSetting() const noexcept final {
    return {
      .group_size = _group_size,
      .record_size = _record_size,
      .alignment = alignof(float),
    };
  }

  void StartCluster(const float* /*centroid*/) final {}

  void ScoreErrors(const byte_type* /*base*/, uint32_t /*record_size*/,
                   std::span<const uint32_t> ids, std::span<score_t> /*scores*/,
                   score_t* errors) final {
    std::fill_n(errors, ids.size(), score_t{0});
  }

  void BlockErrors(std::span<const byte_type> /*block*/,
                   std::span<score_t> scores, score_t* errors) final {
    std::fill_n(errors, scores.size(), score_t{0});
  }

  void ComputeBlock(std::span<const byte_type> block, score_t threshold,
                    score_t* out) final {
    SDB_ASSERT(block.size() % _record_size == 0);
    size_t left = block.size() / _record_size;
    if (_levels == 0) {
      const byte_type* q = _cb->Query();
      for (size_t i = 0; i < left; ++i) {
        out[i] = ComputeDistance<M>(q, block.data() + i * _record_size, _d);
      }
      return;
    }
    if constexpr (M != VectorMetric::L1) {
      const byte_type* p = block.data();
      while (left != 0) {
        const size_t len = std::min(kPanoramaBatch, left);
        ScoreBatch(p, len, threshold, out);
        p += len * _record_size;
        out += len;
        left -= len;
      }
    }
  }

 private:
  void ScoreBatch(const byte_type* p, size_t len, score_t score, score_t* out) {
    const auto& full = _cb->Panorama();
    const PanoramaLayout pano{full.d, full.n_levels, len};
    const auto* cums = reinterpret_cast<const float*>(p);
    const byte_type* codes = p + len * (_levels + 1) * sizeof(float);
    constexpr bool kL2 = M == VectorMetric::L2Sqr;
    const float threshold = std::nextafter(
      kL2 ? -score : score, kL2 ? std::numeric_limits<float>::max()
                                : std::numeric_limits<float>::lowest());
    std::fill_n(out, len, std::numeric_limits<score_t>::lowest());
    const size_t alive = PanoramaFilter<M>(
      pano, reinterpret_cast<const uint8_t*>(codes), cums, _cb->QueryData(),
      _cb->QueryCums(), len, _active, _byteset, _exact, _dots, threshold);
    for (size_t i = 0; i < alive; ++i) {
      const auto idx = _active[i];
      SDB_ASSERT(idx < len);
      if constexpr (M == VectorMetric::L2Sqr) {
        out[idx] = -_exact[idx];
      } else {
        out[idx] = _exact[idx];
      }
    }
  }

  std::shared_ptr<const PanoramaQuantizerCodebook<M>> _cb;
  uint32_t _d;
  uint32_t _levels;
  uint32_t _record_size;
  uint32_t _group_size = 1;
  std::vector<uint32_t> _active;
  std::vector<uint8_t> _byteset;
  std::vector<float> _exact;
  std::vector<float> _dots;
};

template<VectorMetric M>
std::unique_ptr<QuantizerReader> PanoramaQuantizerCodebook<M>::MakeReader()
  const {
  return MakeReaderT<PanoramaQuantizerCodebook<M>, PanoramaQuantizerReader<M>>(
    this);
}

template<VectorMetric M>
std::shared_ptr<const QuantizerCodebook>
PanoramaQuantizerStats<M>::MakeCodebook(std::span<const float> query) const {
  return MakeCodebookT<PanoramaQuantizerStats<M>, PanoramaQuantizerCodebook<M>>(
    this, query);
}

}  // namespace

std::shared_ptr<const QuantizerStats> MakePanoramaStats(
  VectorMetric metric, uint32_t d, std::span<const byte_type> blob) {
  std::shared_ptr<const QuantizerStats> stats;
  Resolve<RawMetricAxis>(metric, [&]<VectorMetric M> {
    stats = std::make_shared<const PanoramaQuantizerStats<M>>(d, blob);
  });
  return stats;
}

std::unique_ptr<QuantizerWriter> MakePanoramaWriter(uint32_t d,
                                                    VectorMetric metric) {
  return std::make_unique<PanoramaQuantizerWriter>(d, metric);
}

}  // namespace irs::quantizers
