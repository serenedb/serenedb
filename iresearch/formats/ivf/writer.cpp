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

#include "iresearch/formats/ivf/writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/random/internal/pcg_engine.h>
#include <absl/random/random.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <span>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/index_writer.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {
namespace {

constexpr uint32_t kDefaultClusterIters = 25;
constexpr uint64_t kMinCentroidTrainSample = 256;
constexpr uint32_t kTrainSeed = 0x51ED270Bu;

class ColumnPayloadRows final : public IvfPayloadRows {
 public:
  ColumnPayloadRows(const ColumnReader& vectors, ReadContext& ctx,
                    std::span<const doc_id_t> docs, uint32_t d, bool normalize)
    : _vectors{vectors},
      _ctx{ctx},
      _docs{docs},
      _d{d},
      _normalize{normalize},
      _scratch{vectors.Type()} {
    SDB_ASSERT(vectors.Child());
  }

  const float* Read(size_t first, size_t n) final {
    const auto docs = _docs.subspan(first, n);
    const auto run_end = [&](size_t begin) {
      return static_cast<size_t>(
        std::is_sorted_until(docs.begin() + begin, docs.end()) - docs.begin());
    };
    size_t end = run_end(0);
    if (end == n) {
      return ReadAscending(docs);
    }
    _joined.clear();
    _joined.reserve(n * _d);
    for (size_t begin = 0; begin < n; begin = end) {
      end = run_end(begin);
      const auto run = docs.subspan(begin, end - begin);
      const float* rows = ReadAscending(run);
      _joined.insert(_joined.end(), rows, rows + run.size() * _d);
    }
    return _joined.data();
  }

 private:
  const float* ReadAscending(std::span<const doc_id_t> docs) {
    if (docs.front() < _next_doc) {
      _scan = _vectors.InitScan(_ctx);
    }
    _next_doc = docs.back() + 1;
    auto& out = _scratch.Reset();
    column_internal::GatherRows(_vectors, _scan, DocRows{docs}, out,
                                /*out_offset=*/0, /*whole_output=*/true);
    float* rows = duckdb::FlatVector::GetDataMutable<float>(
      duckdb::ArrayVector::GetChildMutable(out));
    if (_normalize) {
      NormalizeRows(rows, docs.size(), _d);
    }
    return rows;
  }

  const ColumnReader& _vectors;
  ReadContext& _ctx;
  std::span<const doc_id_t> _docs;
  uint32_t _d;
  bool _normalize;
  ColumnReader::VectorScratch _scratch;
  ColumnReader::ScanState _scan;
  doc_id_t _next_doc = std::numeric_limits<doc_id_t>::max();
  std::vector<float> _joined;
};

}  // namespace

BuiltIvf IvfBuilder::Compute(IvfBuildCoordinator& coordinator,
                             const ColumnReader& vector_column,
                             ReadContext& ctx, QuantizerWriter* qw) const {
  SDB_ASSERT(qw);
  const auto d = static_cast<uint32_t>(vector_column.ArraySize());
  const auto rows = vector_column.RowCount();

  BuiltIvf result;
  result.d = d;
  if (rows == 0 || d == 0) {
    return result;
  }

  const bool needs_centroid = QuantizerNeedsCentroid(_info.quant.kind);
  const bool normalize = _info.metric == VectorMetric::Cosine;
  const size_t train_cap = qw->TrainSamples(rows);
  const bool stream_train = train_cap == QuantizerWriter::kTrainStreaming;
  const bool sample_train = train_cap != 0 && !stream_train;
  const bool train_residuals = sample_train && needs_centroid;

  auto centroids = CentroidsBuilder::Create(
    *coordinator.MakeTrainer({.metric = _info.metric, .d = d}), vector_column,
    ctx, rows, _info.metric, d,
    CentroidsBuildParams{
      .posting_size = _info.posting_size,
      .sample_factor = _info.sample_factor,
      .min_train_sample = needs_centroid ? kMinCentroidTrainSample : 0,
    });
  const size_t n_clusters = centroids.NumClusters();

  std::vector<float> train;
  size_t train_seen = 0;
  absl::random_internal::pcg32_oneseq_engine train_rng{kTrainSeed};

  std::vector<uint32_t> doc_cluster;
  doc_cluster.reserve(rows);
  std::vector<doc_id_t> valid_rows;
  valid_rows.reserve(rows);

  {
    std::vector<float> gather;
    gather.reserve(STANDARD_VECTOR_SIZE * d);
    const auto assigner = coordinator.MakeAssigner({
      .metric = _info.metric,
      .d = d,
      .centroids = centroids.RootCentroids(),
      .max_rows = rows,
      .buffer = {gather.data(), gather.capacity()},
    });
    std::vector<std::span<const float>> cents(
      needs_centroid ? STANDARD_VECTOR_SIZE : 0);
    size_t gathered = 0;
    const auto reservoir = [&] -> float* {
      size_t slot = train_seen;
      if (train_seen >= train_cap) {
        slot = absl::Uniform<size_t>(train_rng, 0, train_seen + 1);
      } else {
        train.insert(train.end(), d, 0.f);
      }
      ++train_seen;
      return slot < train_cap ? train.data() + slot * d : nullptr;
    };
    const auto flush = [&] {
      if (gathered == 0) {
        return;
      }
      if (normalize) {
        NormalizeRows(gather.data(), gathered, d);
      }
      auto assigned = centroids.AssignCentroids(
        *assigner, {gather.data(), gathered * d}, d,
        needs_centroid ? std::span{cents.data(), gathered}
                       : std::span<std::span<const float>>{});
      SDB_ASSERT(assigned.ids.size() == gathered);
      const size_t base = doc_cluster.size();
      doc_cluster.resize(base + gathered);
      for (size_t j = 0; j < gathered; ++j) {
        const auto cluster = static_cast<uint32_t>(assigned.ids[j]);
        doc_cluster[base + assigned.perm[j]] = cluster;
        if (needs_centroid) {
          SDB_ASSERT(!cents[j].empty());
          result.cluster_centroids.try_emplace(cluster, cents[j]);
        }
        if (sample_train) {
          if (float* dst = reservoir()) {
            const float* v = gather.data() + j * d;
            if (train_residuals) {
              const auto c = cents[j];
              for (uint32_t t = 0; t < d; ++t) {
                dst[t] = v[t] - c[t];
              }
            } else {
              std::memcpy(dst, v, size_t{d} * sizeof(float));
            }
          }
        }
      }
      if (stream_train) {
        qw->Train(gather.data(), gathered);
      }
      gather.clear();
      gathered = 0;
    };
    StreamRowBatches(vector_column, rows, ctx,
                     [&](uint64_t first, duckdb::idx_t n, const float* p,
                         const duckdb::ValidityMask& mask) {
                       for (duckdb::idx_t k = 0; k < n; ++k) {
                         if (!mask.RowIsValid(k)) {
                           continue;
                         }
                         valid_rows.push_back(first + k);
                         const float* v = p + static_cast<size_t>(k) * d;
                         gather.insert(gather.end(), v, v + d);
                         if (++gathered >= STANDARD_VECTOR_SIZE) {
                           flush();
                         }
                       }
                     });
    flush();
    SDB_ASSERT(doc_cluster.size() == valid_rows.size());
  }
  if (valid_rows.empty()) {
    return result;
  }

  if (sample_train && train_seen != 0) {
    qw->Train(train.data(), train.size() / d);
  }

  result.cluster_offsets.assign(n_clusters + 1, 0);
  for (const uint32_t c : doc_cluster) {
    ++result.cluster_offsets[c + 1];
  }
  for (size_t c = 0; c < n_clusters; ++c) {
    result.cluster_offsets[c + 1] += result.cluster_offsets[c];
  }
  result.cluster_docs.resize(valid_rows.size());
  result.assign_order.resize(valid_rows.size());
  {
    std::vector<uint64_t> cursor(result.cluster_offsets.begin(),
                                 result.cluster_offsets.begin() + n_clusters);
    for (size_t i = 0; i < valid_rows.size(); ++i) {
      const auto at = cursor[doc_cluster[i]]++;
      result.cluster_docs[at] = valid_rows[i];
      result.assign_order[at] = static_cast<uint32_t>(i);
    }
  }

  result.centroids = std::move(centroids);
  result.empty = false;
  return result;
}

class IvfTermIterator final : public TermOnlyIterator {
 public:
  static constexpr size_t kWidth = kCentroidTermWidth;

  IvfTermIterator(std::span<const doc_id_t> cluster_docs,
                  std::span<const uint64_t> cluster_offsets)
    : _cluster_docs{cluster_docs},
      _cluster_offsets{cluster_offsets},
      _count{cluster_offsets.empty() ? 0 : cluster_offsets.size() - 1},
      _terms(_count * kWidth) {
    for (size_t c = 0; c < _count; ++c) {
      EncodeCentroidTerm(static_cast<uint32_t>(c), _terms.data() + c * kWidth);
    }
  }

  bytes_view value() const noexcept final {
    return {_terms.data() + _cur * kWidth, kWidth};
  }

  bool next() final {
    if (_next >= _count) {
      return false;
    }
    _cur = _next++;
    const doc_id_t* p = _cluster_docs.data() + _cluster_offsets[_cur];
    const size_t len = _cluster_offsets[_cur + 1] - _cluster_offsets[_cur];
    _doc_itr.Reset({p, len});
    return true;
  }

  TermPostings& postings() noexcept final { return _doc_itr; }

  Attribute* GetMutable(TypeInfo::type_id) noexcept final { return nullptr; }

  size_t NextTermsWithPostings(std::span<bytes_view> terms,
                               std::span<PostingRows> postings,
                               IndexFeatures /*features*/) final {
    const auto n = std::min({terms.size(), postings.size(), _count - _next});
    if (n == 0) {
      return 0;
    }
    const auto first = _next;
    for (size_t i = 0; i < n; ++i) {
      // a cluster's docs are one contiguous slice: always a single span
      const auto b = _cluster_offsets[first + i];
      const auto e = _cluster_offsets[first + i + 1];
      postings[i] = {.span = {.docs = _cluster_docs.data() + b,
                              .pos = nullptr,
                              .offs_start = nullptr,
                              .offs_end = nullptr,
                              .count = static_cast<size_t>(e - b)}};
      terms[i] = bytes_view{_terms.data() + (first + i) * kWidth, kWidth};
    }
    _next += n;
    _cur = _next == 0 ? 0 : _next - 1;
    return n;
  }

 private:
  class DocIter final : public TermPostings {
   public:
    void Reset(std::span<const doc_id_t> docs) noexcept { _docs = docs; }

    uint32_t NextDocs(doc_id_t* docs, uint32_t* /*freqs*/) noexcept final {
      const auto n = static_cast<uint32_t>(
        std::min<size_t>(_docs.size(), doc_limits::kBlockSize));
      std::copy_n(_docs.data(), n, docs);
      _docs = _docs.subspan(n);
      return n;
    }

   private:
    std::span<const doc_id_t> _docs;
  };

  std::span<const doc_id_t> _cluster_docs;
  std::span<const uint64_t> _cluster_offsets;
  size_t _count;
  std::vector<byte_type> _terms;
  DocIter _doc_itr;
  size_t _cur = 0;
  size_t _next = 0;
};

IvfTermReader::IvfTermReader(
  std::unique_ptr<IvfPayloadRows> rows, std::unique_ptr<IvfEncoder> encoder,
  field_id postings_id, std::span<const doc_id_t> cluster_docs,
  std::span<const uint64_t> cluster_offsets, QuantizerWriter* qw, uint32_t d,
  const irs::containers::FlatHashMap<uint32_t, std::span<const float>>*
    cluster_centroids)
  : _rows{std::move(rows)},
    _encoder{std::move(encoder)},
    _cluster_docs{cluster_docs},
    _cluster_offsets{cluster_offsets},
    _qw{qw},
    _d{d},
    _cluster_centroids{cluster_centroids},
    _count{cluster_offsets.empty() ? 0 : cluster_offsets.size() - 1},
    _meta{postings_id, IndexFeatures::Vec},
    _it{std::make_unique<IvfTermIterator>(_cluster_docs, _cluster_offsets)} {
  SDB_ASSERT(qw->BlockSetting().record_size != 0);
  key_width = kCentroidTermWidth;
}

IvfTermReader::~IvfTermReader() = default;

TermOnlyIterator& IvfTermReader::iterator() const { return *_it; }

void IvfTermReader::WriteTermPayload(duckdb::WriteStream& out,
                                     std::span<const doc_id_t> docs) {
  SDB_ASSERT(_qw);
  const size_t cluster = _term_idx++;
  if (_cluster_centroids) {
    const auto it = _cluster_centroids->find(static_cast<uint32_t>(cluster));
    if (it != _cluster_centroids->end()) {
      SDB_ASSERT(it->second.size() == _d);
      _qw->SetClusterCentroid(it->second.data());
    }
  }
  size_t first = _cluster_offsets[cluster];
  const size_t end = _cluster_offsets[cluster + 1];
  SDB_ASSERT(absl::c_equal(docs, _cluster_docs.subspan(first, end - first)));
  while (first < end) {
    const auto n = std::min<size_t>(STANDARD_VECTOR_SIZE, end - first);
    _encoder->Encode(out, first, n);
    first += n;
  }
}

void IvfTermReader::Finish(duckdb::WriteStream& out) {
  _encoder->Finish(out);
  _encoder.reset();
}

void IvfWriter::Compute(const ColumnReader& col, ReadContext& ctx) {
  const auto& vectors =
    col.Type().id() == duckdb::LogicalTypeId::LIST ? *col.Child() : col;
  const auto d = static_cast<uint32_t>(vectors.ArraySize());
  const IvfBuilder builder{_info};
  _result.qw = MakeQuantizerWriter(
    _info.quant, d, EffectiveQuantMetric(_info.metric), kDefaultClusterIters);
  _result.data = builder.Compute(_coordinator, vectors, ctx, _result.qw.get());
  _built = !_result.data.empty;
}

void IvfWriter::Flush(IndexWriter& index) {
  if (!_built) {
    return;
  }
  auto& out = index.BlocksOut();
  auto meta = _result.data.centroids.Serialize(out);
  meta.stats = out.Position();
  _result.qw->Serialize(out);
  index.AddIvf(_info.index_id, meta);
}

const BasicTermReader* IvfWriter::ClusterReader(
  ReadContext& ctx, const SegmentReader& col_reader) {
  if (!_built) {
    return nullptr;
  }
  if (!_reader) {
    const auto* vectors = col_reader.Column(_info.column_id);
    SDB_ASSERT(vectors);
    if (vectors->Type().id() == duckdb::LogicalTypeId::LIST) {
      vectors = vectors->Child();
    }
    const auto& data = _result.data;
    auto rows = std::make_unique<ColumnPayloadRows>(
      *vectors, ctx, data.cluster_docs, data.d,
      _info.metric == VectorMetric::Cosine);
    auto encoder = _coordinator.MakeEncoder({
      .d = data.d,
      .qw = _result.qw.get(),
      .rows = rows.get(),
      .assign_order = data.assign_order,
    });
    _reader = std::make_unique<IvfTermReader>(
      std::move(rows), std::move(encoder), _info.index_id, data.cluster_docs,
      data.cluster_offsets, _result.qw.get(), data.d, &data.cluster_centroids);
  }
  return _reader.get();
}

IvfWriter::IvfWriter(AnnInfo info)
  : _info{info}, _coordinator{MakeIvfBuildBackend(_info)} {}

}  // namespace irs
