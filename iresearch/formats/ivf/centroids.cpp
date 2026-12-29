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

#include "iresearch/formats/ivf/centroids.hpp"

#include <absl/algorithm/container.h>
#include <absl/random/distributions.h>
#include <absl/random/internal/pcg_engine.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <deque>
#include <functional>
#include <limits>
#include <utility>

#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/blas.hpp"
#include "iresearch/utils/math/shuffle.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/array.hpp"

namespace irs {
namespace {

constexpr size_t kTileQueries = 4;
constexpr size_t kTileWork = size_t{1} << 16;

void SquaredNorms(std::span<const float> rows, size_t d,
                  std::vector<float>& out) {
  out.resize(rows.size() / d);
  for (size_t i = 0; i < out.size(); ++i) {
    const float* row = rows.data() + i * d;
    out[i] = duckdb::InnerProductOp::Operation(row, row, d);
  }
}

void Dots(const float* queries, size_t nq, const float* centroids, size_t nc,
          size_t d, float* out) {
  const auto m = static_cast<int>(nc);
  const auto n = static_cast<int>(nq);
  const auto k = static_cast<int>(d);
  const float one = 1.f;
  const float zero = 0.f;
  sgemm_("T", "N", &m, &n, &k, &one, centroids, &k, queries, &k, &zero, out,
         &m);
}

template<VectorMetric Metric>
float FromDot(float dot, float query_norm, float centroid_norm) {
  if constexpr (Metric == VectorMetric::L2Sqr) {
    return -(query_norm + centroid_norm - 2.f * dot);
  } else if constexpr (Metric == VectorMetric::InnerProduct) {
    return dot;
  } else {
    static_assert(Metric == VectorMetric::Cosine);
    const auto denominator = std::sqrt(static_cast<double>(query_norm) *
                                       static_cast<double>(centroid_norm));
    if (denominator == 0) {
      return 0;
    }
    const auto similarity = static_cast<float>(dot / denominator);
    return std::max(-1.f, std::min(similarity, 1.f));
  }
}

constexpr size_t kTrainSeed = 42;
constexpr uint64_t kSampleSegmentOversample = 4;
constexpr size_t kMaxFanout = 1024;
constexpr size_t kTrainPointsPerCentroid = 256;
constexpr size_t kClusterRedos = 1;
constexpr size_t kLayerRanges = 64;
constexpr size_t kNoParent = std::numeric_limits<size_t>::max();

struct LayerLayout {
  size_t n_total;
  size_t body_start;
  size_t offsets_start;

  static LayerLayout Read(duckdb::InputFileReader& in, size_t d) {
    const size_t n_total = in.Read<uint64_t>();
    const size_t body_start = BodyStart(in.Position());
    return {n_total, body_start, body_start + n_total * d * sizeof(float)};
  }
  static size_t BodyStart(uint64_t position) {
    return static_cast<size_t>(position + (-position & (alignof(float) - 1)));
  }
  static void PadBody(duckdb::WriteStream& out) {
    for (auto pad = BodyStart(out.Position()) - out.Position(); pad != 0;
         --pad) {
      out.Write<byte_type>(0);
    }
  }
  size_t CentroidPos(size_t start, size_t d) const {
    return body_start + start * d * sizeof(float);
  }
  size_t OffsetsPos(size_t start) const {
    return offsets_start + start * sizeof(size_t);
  }
  size_t FooterPos() const {
    return offsets_start + (n_total + 1) * sizeof(size_t);
  }
};

size_t GatherTrainingSample(const ColumnReader& vector_column, uint64_t rows,
                            uint32_t d, ReadContext& ctx,
                            std::span<float> sample, uint32_t seed) {
  const uint64_t n_train = sample.size() / d;
  absl::random_internal::pcg32_oneseq_engine rng{seed};
  uint64_t seen = 0;
  const auto reservoir_sink = [&](uint64_t /*first*/, duckdb::idx_t n,
                                  const float* data,
                                  const duckdb::ValidityMask& mask) {
    for (duckdb::idx_t k = 0; k < n; ++k) {
      if (!mask.RowIsValid(k)) {
        continue;
      }
      const float* v = data + static_cast<size_t>(k) * d;
      if (seen < n_train) {
        std::memcpy(sample.data() + seen * d, v, d * sizeof(float));
      } else {
        const uint64_t j = absl::Uniform<uint64_t>(rng, 0, seen + 1);
        if (j < n_train) {
          std::memcpy(sample.data() + j * d, v, d * sizeof(float));
        }
      }
      ++seen;
    }
  };

  const auto* child = vector_column.Child();
  SDB_ASSERT(child);
  const size_t n_seg = child->DataBlocks().size();
  if (n_seg <= 1 || n_train * kSampleSegmentOversample >= rows) {
    StreamRowBatches(vector_column, {{0, rows}}, ctx, reservoir_sink);
  } else {
    std::vector<size_t> order(n_seg);
    absl::c_iota(order, size_t{0});
    absl::random_internal::pcg32_oneseq_engine seg_rng{seed};
    Shuffle<size_t>(order, seg_rng);

    ColumnReader::VectorScratch scratch{vector_column.Type()};
    auto scan = vector_column.InitScan(ctx);
    for (size_t i = 0; i < n_seg && seen < n_train; ++i) {
      const uint64_t w_begin = child->DataBlockFirstRow(order[i]);
      const uint64_t w_end = child->DataBlockFirstRow(order[i] + 1);
      const uint64_t r_lo = (w_begin + d - 1) / d;
      const uint64_t r_hi = w_end / d;
      if (r_lo >= r_hi) {
        continue;
      }
      if (r_lo < vector_column.GatherCursor(scan)) {
        scan = vector_column.InitScan(ctx);
      }
      if (const uint64_t cur = vector_column.GatherCursor(scan); r_lo > cur) {
        vector_column.Skip(scan, static_cast<duckdb::idx_t>(r_lo - cur));
      }
      for (uint64_t off = r_lo; off < r_hi;) {
        const auto n = static_cast<duckdb::idx_t>(
          std::min<uint64_t>(STANDARD_VECTOR_SIZE, r_hi - off));
        auto& out = scratch.Reset();
        vector_column.Scan(scan, out, n);
        reservoir_sink(off, n,
                       duckdb::FlatVector::GetData<float>(
                         duckdb::ArrayVector::GetChildMutable(out)),
                       duckdb::FlatVector::Validity(out));
        off += n;
      }
    }
  }
  return static_cast<size_t>(std::min<uint64_t>(seen, n_train));
}

class CellBuffer {
 public:
  CellBuffer(duckdb::BufferManager* buffers, size_t floats) {
    if (buffers && floats != 0) {
      _pinned = buffers->Allocate(duckdb::MemoryTag::EXTENSION,
                                  floats * sizeof(float), false);
      _rows = {reinterpret_cast<float*>(_pinned.GetDataMutable()), floats};
    } else {
      _heap.resize(floats);
      _rows = _heap;
    }
  }

  std::span<float> Rows() const noexcept { return _rows; }

 private:
  duckdb::BufferHandle _pinned;
  ScratchVector<float> _heap;
  std::span<float> _rows;
};

struct BuildSettings {
  size_t posting_size;
  size_t max_fanout;
  size_t niter;
  size_t cell_rows;
  duckdb::BufferManager* buffers;
  VectorMetric metric;
  ClusteringAlgo algo;
  EMeansTraining training;

  bool IsLeaf(size_t sample_size) const noexcept {
    return sample_size <= posting_size;
  }

  size_t Fanout(size_t sample_size) const noexcept {
    size_t f = (sample_size + posting_size - 1) / posting_size;
    while (f > max_fanout) {
      f = static_cast<size_t>(std::ceil(std::sqrt(static_cast<double>(f))));
    }
    return std::max<size_t>(2, f);
  }
};

size_t RemoveEmptyCentroids(std::vector<float>& centroids,
                            std::span<size_t> ids, size_t d) {
  size_t kept = 0;
  size_t prev = std::numeric_limits<size_t>::max();
  for (auto& id : ids) {
    SDB_ASSERT(prev == std::numeric_limits<size_t>::max() || id >= prev);
    SDB_ASSERT((id + 1) * d <= centroids.size());
    if (id != prev) {
      prev = id;
      if (kept != id) {
        std::copy_n(centroids.begin() + id * d, d,
                    centroids.begin() + kept * d);
      }
      ++kept;
    }
    id = kept - 1;
  }
  centroids.resize(kept * d);
  return kept;
}

std::vector<float> TrainNode(const BuildSettings& settings,
                             std::span<const float> rows, size_t k, size_t d,
                             std::vector<float>& rotation) {
  const size_t n = rows.size() / d;
  const float* basis = nullptr;
  if (settings.algo == ClusteringAlgo::FlatSuperKMeans) {
    if (rotation.empty()) {
      rotation = MakeRotation(static_cast<uint32_t>(d), kTrainSeed);
    }
    basis = rotation.data();
  }
  return TrainCentroids(
    settings.metric, rows.data(), n, static_cast<uint32_t>(k),
    static_cast<uint32_t>(d), kTrainSeed, static_cast<uint32_t>(settings.niter),
    static_cast<uint32_t>(kClusterRedos), settings.algo, basis);
}

std::vector<float> TrainStream(const BuildSettings& settings, size_t n,
                               size_t sample_size, size_t k, size_t d,
                               EMeansReader read) {
  constexpr size_t kShuffleRows = 8192;
  const size_t epoch_rows =
    settings.training == EMeansTraining::Full ? n : std::min(sample_size, n);
  const size_t window_rows = std::min(
    epoch_rows, std::max(k, std::min(settings.cell_rows, kShuffleRows)));
  CellBuffer window{settings.buffers, window_rows * d};
  return TrainStreamingEMeans(
    settings.metric, n, epoch_rows, static_cast<uint32_t>(k),
    static_cast<uint32_t>(d), kTrainSeed, static_cast<uint32_t>(settings.niter),
    window.Rows(), read);
}

auto BuildAndSplit(std::span<float> data, size_t d, std::span<size_t> ids,
                   std::span<size_t> perm, size_t n_clusters,
                   const BuildSettings& settings,
                   std::vector<float>& rotation) {
  const size_t n = data.size() / d;
  const size_t cap = kTrainPointsPerCentroid * n_clusters;
  auto centroids = [&] {
    if (n <= cap || settings.training == EMeansTraining::Full) {
      return TrainNode(settings, data, n_clusters, d, rotation);
    }
    if (settings.training == EMeansTraining::Fresh) {
      return TrainStream(
        settings, n, cap, n_clusters, d,
        [&](std::span<const TrainingRange> ranges, EMeansSink sink) {
          for (const auto [first, count] : ranges) {
            sink(data.subspan(first * d, count * d));
          }
        });
    }
    ScratchVector<float> strided(cap * d);
    for (size_t i = 0; i < cap; ++i) {
      std::copy_n(data.begin() + (i * n / cap) * d, d, strided.begin() + i * d);
    }
    return TrainNode(settings, strided, n_clusters, d, rotation);
  }();
  AssignNearestGrouped(settings.metric, centroids, d, data, ids, perm);
  RemoveEmptyCentroids(centroids, ids, d);
  return centroids;
}

void Recenter(std::span<float> centroid, std::span<const float> rows, size_t d,
              VectorMetric metric) {
  std::vector<float> kept;
  const auto trainable = TrainableRows(rows, d, kept);
  const size_t n = trainable.size() / d;
  std::vector<double> sum(d, 0.0);
  for (size_t i = 0; i < n; ++i) {
    const float* x = trainable.data() + i * d;
    for (size_t t = 0; t < d; ++t) {
      sum[t] += x[t];
    }
  }
  for (size_t t = 0; t < d; ++t) {
    centroid[t] = static_cast<float>(sum[t] / static_cast<double>(n));
  }
  if (VectorMetricIsAngular(metric)) {
    NormalizeRows(centroid.data(), 1, static_cast<uint32_t>(d));
  }
}

template<typename Fn>
void ForEachGroup(std::span<const size_t> ids, size_t n_groups, Fn&& fn) {
  for (size_t i = 0, current = 0; i < n_groups; ++i) {
    const size_t start = current;
    while (current < ids.size() && ids[current] == i) {
      ++current;
    }
    fn(i, start, current - start);
  }
}

void Build(std::vector<CentroidsBuilder::Node>& nodes, std::span<float> data,
           size_t d, std::span<size_t> ids, std::span<size_t> perm,
           const BuildSettings& settings, size_t parent,
           std::vector<float>& rotation,
           std::vector<CentroidsLeafRows>& leaves) {
  struct CentroidsEntry {
    size_t parent;
    std::span<float> sample;
    std::span<size_t> ids;
    std::span<size_t> perm;
  };
  std::deque<CentroidsEntry> centroids_build = {CentroidsEntry{
    .parent = parent,
    .sample = data,
    .ids = ids,
    .perm = perm,
  }};
  const auto leaf = [&](size_t node, size_t slot, std::span<float> rows) {
    leaves.push_back({
      .node = node,
      .slot = slot,
      .first = static_cast<size_t>(rows.data() - data.data()) / d,
      .count = rows.size() / d,
    });
  };

  while (!centroids_build.empty()) {
    const auto entry = centroids_build.front();
    size_t sample_size = entry.sample.size() / d;
    centroids_build.pop_front();
    if (settings.IsLeaf(sample_size)) {
      if (entry.parent < nodes.size()) {
        leaf(entry.parent, nodes[entry.parent].children.size(), entry.sample);
        nodes[entry.parent].leafs++;
        nodes[entry.parent].children.emplace_back(0);
      } else if (sample_size > 0) {
        auto centroids = TrainNode(settings, entry.sample, 1, d, rotation);
        leaf(nodes.size(), 0, entry.sample);
        nodes.emplace_back(CentroidsBuilder::Node{
          .centroids = std::move(centroids), .children = {0}, .leafs = 1});
      }
      // centroid from parent will route to this posting
      continue;
    }
    const size_t n_clusters = settings.Fanout(sample_size);
    auto centroids = BuildAndSplit(entry.sample, d, entry.ids, entry.perm,
                                   n_clusters, settings, rotation);
    size_t n_built = centroids.size() / d;

    if (n_built == 1) {
      centroids.resize(d * n_clusters);
      const auto c = std::span{centroids}.first(d);
      for (size_t c_id = 1; c_id < n_clusters; ++c_id) {
        absl::c_copy(c, centroids.begin() + c_id * d);
      }
      auto chunk = (sample_size + n_clusters - 1) / n_clusters;
      for (size_t i = 0; i < sample_size; ++i) {
        entry.ids[i] = i / chunk;
      }
      n_built = n_clusters;
    }

#ifdef SDB_DEV
    ForEachGroup(entry.ids, n_built, [&](size_t g, size_t, size_t count) {
      SDB_ASSERT(count < sample_size);
    });
#endif

    if (entry.parent < nodes.size()) {
      nodes[entry.parent].children.emplace_back(nodes.size());
    }
    nodes.emplace_back(
      CentroidsBuilder::Node{.centroids = std::move(centroids)});
    ForEachGroup(entry.ids, n_built, [&](size_t, size_t start, size_t count) {
      centroids_build.emplace_back(CentroidsEntry{
        .parent = nodes.size() - 1,
        .sample = entry.sample.subspan(start * d, count * d),
        .ids = entry.ids.subspan(start, count),
        .perm =
          entry.perm.empty() ? entry.perm : entry.perm.subspan(start, count),
      });
    });
  }
}

void CountLeafs(std::vector<CentroidsBuilder::Node>& nodes) {
  for (size_t i = nodes.size(); i--;) {
    for (auto&& child : nodes[i].children) {
      if (child == 0) {
        continue;
      }
      SDB_ASSERT(child > i);
      nodes[i].leafs += nodes[child].leafs;
    }
  }
}

BuildSettings MakeSettings(const CentroidsBuildParams& params,
                           VectorMetric metric, uint32_t d,
                           duckdb::BufferManager* buffers) {
  const bool streaming = params.training != EMeansTraining::Fixed;
  if (streaming && params.algo != ClusteringAlgo::Auto &&
      params.algo != ClusteringAlgo::EMeans) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Streaming training requires e-means"));
  }
  constexpr size_t kDefaultStreamBytes = 64 * 1024 * 1024;
  const size_t budget =
    params.cell_bytes || !streaming ? params.cell_bytes : kDefaultStreamBytes;
  return {
    .posting_size = std::max<size_t>(1, params.posting_size),
    .max_fanout = params.max_fanout != 0 ? params.max_fanout : kMaxFanout,
    .niter = params.niter,
    .cell_rows = budget
                   ? std::max<size_t>(1, budget / (size_t{d} * sizeof(float)))
                   : std::numeric_limits<size_t>::max(),
    .buffers = buffers,
    .metric = metric,
    .algo = streaming ? ClusteringAlgo::EMeans : params.algo,
    .training = params.training,
  };
}

}  // namespace

struct CentroidsBuilder::BuildContext {
  CentroidsSource& source;
  BuildSettings settings;
  CellSink sink;
};

std::vector<CentroidsNode> CentroidsNode::Deserialize(
  duckdb::InputFileReader& in, size_t level, size_t d,
  std::span<const size_t> starts, std::span<const size_t> sizes) {
  SDB_ASSERT(starts.size() == sizes.size());
  const auto layout = LayerLayout::Read(in, d);
  std::vector<CentroidsNode> nodes;
  nodes.reserve(starts.size());
  for (auto&& [start, size] : std::views::zip(starts, sizes)) {
    CentroidsNode node{level, d};
    node.size = size;

    in.Seek(layout.CentroidPos(start, d));
    node.centroids.resize(node.size * d);
    if (node.size != 0) {
      in.ReadOnce(reinterpret_cast<byte_type*>(node.centroids.data()),
                  node.size * sizeof(node.centroids[0]) * d);
    }

    if (level > 0) {
      node.child_offsets.resize(node.size + 1);
      in.Seek(layout.OffsetsPos(start));
      in.ReadOnce(reinterpret_cast<byte_type*>(node.child_offsets.data()),
                  (node.size + 1) * sizeof(size_t));
    }
    nodes.emplace_back(std::move(node));
  }
  if (level > 0) {
    in.Seek(layout.FooterPos());
  }
  return nodes;
}

std::vector<CentroidsNodeView> CentroidsNode::ReadLayer(
  duckdb::InputFileReader& in, size_t level, size_t d,
  std::span<const size_t> starts, std::span<const size_t> sizes,
  LayerBuffers& bufs, size_t& n_total) {
  SDB_ASSERT(starts.size() == sizes.size());
  const auto layout = LayerLayout::Read(in, d);
  n_total = layout.n_total;
  std::vector<CentroidsNodeView> nodes;
  nodes.reserve(starts.size());
  const auto& file = *in.File();
  if (!file.IsMapped()) {
    bufs.centroids.reserve(starts.size());
  }
  containers::SmallVector<duckdb::FileRange, kLayerRanges> ranges;
  for (auto&& [start, size] : std::views::zip(starts, sizes)) {
    if (size == 0) {
      continue;
    }
    ranges.push_back({.offset = layout.CentroidPos(start, d),
                      .size = size * d * sizeof(float)});
    if (level > 0) {
      ranges.push_back({.offset = layout.OffsetsPos(start),
                        .size = (size + 1) * sizeof(size_t)});
    }
  }
  file.Prefetch(ranges);
  bufs.child_offsets.reserve(starts.size());
  for (auto&& [start, size] : std::views::zip(starts, sizes)) {
    CentroidsNodeView node;
    node.base = start;
    node.size = size;
    if (size == 0) {
      nodes.emplace_back(node);
      continue;
    }
    auto pinned =
      in.PinShared(layout.CentroidPos(start, d), size * d * sizeof(float));
    const auto* p = pinned.Ptr();
    SDB_ASSERT(reinterpret_cast<uintptr_t>(p) % alignof(float) == 0);
    node.centroids =
      std::span<const float>{reinterpret_cast<const float*>(p), size * d};
    if (pinned.IsValid()) {
      bufs.centroids.push_back(std::move(pinned));
    }
    if (level > 0) {
      auto& off = bufs.child_offsets.emplace_back(size + 1);
      in.Seek(layout.OffsetsPos(start));
      in.ReadData(reinterpret_cast<byte_type*>(off.data()),
                  (size + 1) * sizeof(size_t));
      node.child_offsets = std::span<const size_t>{off.data(), size + 1};
    }
    nodes.emplace_back(node);
  }
  if (level > 0) {
    in.Seek(layout.FooterPos());
  }
  return nodes;
}

void CentroidsNode::Serialize(duckdb::WriteStream& out) const {
  out.Write<uint64_t>(size);
  LayerLayout::PadBody(out);
  if (size != 0) {
    out.WriteData(reinterpret_cast<const byte_type*>(centroids.data()),
                  size * d * sizeof(centroids[0]));
  }
  if (level > 0) {
    SDB_ASSERT(child_offsets.size() == size + 1);
    out.WriteData(reinterpret_cast<const byte_type*>(child_offsets.data()),
                  (size + 1) * sizeof(size_t));
  }
}

CentroidsTree::CentroidsTree(const IvfMeta& meta, field_id field,
                             const duckdb::InputFile& file)
  : _meta{meta}, _field{field}, _file{file} {
  if (_meta.size == 0) {
    _root.Get([&] {
      CentroidsNode root{_meta.level, _meta.d};
      root.size = 0;
      return root;
    });
  }
}

const CentroidsNode& CentroidsTree::Root() const {
  return _root.Get([&] {
    SDB_ASSERT(_meta.size != 0);
    return format_utils::ReadRange(
      _file, _meta.offset, _meta.size, [&](duckdb::InputFileReader& in) {
        const auto layout = LayerLayout::Read(in, _meta.d);
        const auto end =
          _meta.level > 0 ? layout.FooterPos() : layout.OffsetsPos(0);
        if (end != _meta.offset + _meta.size) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INDEX_CORRUPTED),
            ERR_MSG("IVF root of field ", _field, " with ", layout.n_total,
                    " centroids at offset ", _meta.offset,
                    " does not fill its ", _meta.size, " bytes"));
        }
        in.Seek(_meta.offset);
        auto nodes = CentroidsNode::Deserialize(in, _meta.level, _meta.d, {0},
                                                {layout.n_total});
        auto& root = nodes.front();
        if (_meta.metric != VectorMetric::L1 && _meta.d != 0) {
          SquaredNorms(root.centroids, _meta.d, root.norms);
        }
        return std::move(root);
      });
  });
}

void CentroidsTree::Search(std::span<const float> query,
                           duckdb::InputFileReader& in, uint32_t nprobe,
                           std::vector<uint32_t>& out_ids,
                           std::vector<float>* out_centroids,
                           uint32_t beam) const {
  BatchRoutes routes;
  SearchBatch(query, in, nprobe, beam, routes);
  out_ids.reserve(out_ids.size() + routes.probes.size());
  if (out_centroids) {
    out_centroids->reserve(out_centroids->size() +
                           routes.probes.size() * _meta.d);
  }
  for (const auto& probe : routes.probes) {
    out_ids.push_back(probe.cluster);
    if (out_centroids && probe.centroid) {
      out_centroids->insert(out_centroids->end(), probe.centroid,
                            probe.centroid + _meta.d);
    }
  }
}

void CentroidsTree::SearchBatch(std::span<const float> queries,
                                duckdb::InputFileReader& in, uint32_t nprobe,
                                uint32_t beam, BatchRoutes& out) const {
  SDB_ASSERT(in.File().get() == &_file);
  const auto& root = Root();
  const auto d = _meta.d;
  const auto count = static_cast<uint32_t>(queries.size() / d);
  out.probes.clear();
  out.layers.clear();
  if (root.size == 0) {
    out.probes.reserve(count);
    for (uint32_t q = 0; q < count; ++q) {
      out.probes.push_back(
        {.cluster = 0, .query = q, .score = 0.f, .centroid = nullptr});
    }
    return;
  }
  const auto width = beam != 0 ? beam : nprobe;
  if (root.level > 0) {
    in.Seek(_meta.offset + _meta.size);
  }
  struct Scored {
    float dist;
    size_t start;
    size_t count;
  };
  struct Selected {
    size_t start;
    size_t count;
    uint32_t query;
  };
  std::vector<CentroidsNodeView> nodes{CentroidsNodeView{
    .centroids = std::span<const float>{root.centroids},
    .child_offsets = std::span<const size_t>{root.child_offsets},
    .base = 0,
    .size = root.size}};
  std::vector<std::vector<uint32_t>> node_queries(1);
  node_queries[0].resize(count);
  absl::c_iota(node_queries[0], 0);
  std::vector<std::vector<CentroidsNode::Candidate>> leaves(count);
  std::vector<std::vector<Scored>> scored(count);
  std::vector<Selected> selected;
  size_t layer_base = 0;
  size_t layer_total = root.size;
  const auto by_dist_desc = [](const auto& l, const auto& r) {
    return l.dist > r.dist;
  };
  std::vector<float> query_norms;
  std::vector<float> gathered;
  std::vector<float> centroid_norms;
  std::vector<float> dots;
  if (_meta.metric != VectorMetric::L1 && count >= kTileQueries) {
    SquaredNorms(queries, d, query_norms);
  }
  Resolve(_meta.metric, [&]<VectorMetric Metric>() {
    for (size_t level = root.level;; --level) {
      for (size_t n = 0; n < nodes.size(); ++n) {
        const auto& node = nodes[n];
        const auto& own = node_queries[n];
        bool tile = false;
        const float* norms = nullptr;
        if constexpr (Metric != VectorMetric::L1) {
          tile = own.size() >= kTileQueries &&
                 own.size() * node.size * d >= kTileWork;
          if (tile) {
            const float* tile_queries = queries.data();
            if (own.size() != count) {
              gathered.resize(own.size() * size_t{d});
              for (size_t j = 0; j < own.size(); ++j) {
                std::copy_n(queries.data() + size_t{own[j]} * d, d,
                            gathered.data() + j * d);
              }
              tile_queries = gathered.data();
            }
            if (level == root.level) {
              norms = root.norms.data();
            } else {
              SquaredNorms(node.centroids, d, centroid_norms);
              norms = centroid_norms.data();
            }
            dots.resize(own.size() * node.size);
            Dots(tile_queries, own.size(), node.centroids.data(), node.size, d,
                 dots.data());
          }
        }
        for (size_t j = 0; j < own.size(); ++j) {
          const auto q = own[j];
          const float* query = queries.data() + size_t{q} * d;
          for (size_t i = 0; i < node.size; ++i) {
            const auto centroid = node.centroids.subspan(i * d, d);
            float dist;
            if constexpr (Metric != VectorMetric::L1) {
              dist = tile ? FromDot<Metric>(dots[j * node.size + i],
                                            query_norms[q], norms[i])
                          : ComputeDistance<Metric>(query, centroid.data(), d);
            } else {
              dist = ComputeDistance<Metric>(query, centroid.data(), d);
            }
            const bool is_leaf =
              level == 0 || node.child_offsets[i + 1] == node.child_offsets[i];
            if (is_leaf) {
              leaves[q].emplace_back(dist, layer_base + node.base + i,
                                     centroid);
            } else {
              scored[q].push_back(
                {dist, node.child_offsets[i],
                 node.child_offsets[i + 1] - node.child_offsets[i]});
            }
          }
        }
      }
      selected.clear();
      for (uint32_t q = 0; q < count; ++q) {
        auto& own = scored[q];
        const auto k = std::min<size_t>(width, own.size());
        ordering::Select(own.data(), own.size(), k, by_dist_desc);
        for (size_t i = 0; i < k; ++i) {
          selected.push_back({own[i].start, own[i].count, q});
        }
        own.clear();
      }
      if (level == 0 || selected.empty()) {
        break;
      }
      absl::c_sort(selected, [](const Selected& l, const Selected& r) {
        return std::tie(l.start, l.query) < std::tie(r.start, r.query);
      });
      std::vector<size_t> starts;
      std::vector<size_t> sizes;
      node_queries.clear();
      for (const auto& s : selected) {
        if (starts.empty() || starts.back() != s.start) {
          starts.push_back(s.start);
          sizes.push_back(s.count);
          node_queries.emplace_back();
        }
        node_queries.back().push_back(s.query);
      }
      size_t n_total = 0;
      nodes = CentroidsNode::ReadLayer(in, level - 1, d, starts, sizes,
                                       out.layers.emplace_back(), n_total);
      layer_base += layer_total;
      layer_total = n_total;
    }
  });
  for (uint32_t q = 0; q < count; ++q) {
    auto& own = leaves[q];
    const auto k = std::min<size_t>(nprobe, own.size());
    ordering::Select(own.data(), own.size(), k, by_dist_desc);
    const auto best = std::span{own}.first(k);
    ordering::UnstableSort(best, by_dist_desc);
    for (const auto& each : best) {
      out.probes.push_back({.cluster = static_cast<uint32_t>(each.id),
                            .query = q,
                            .score = each.dist,
                            .centroid = each.centroid.data()});
    }
  }
}

ColumnCentroidsSource::ColumnCentroidsSource(const ColumnReader& column,
                                             ReadContext& ctx, uint64_t rows,
                                             bool normalize)
  : _column{column},
    _ctx{ctx},
    _rows{rows},
    _d{static_cast<uint32_t>(column.ArraySize())},
    _normalize{normalize} {}

void ColumnCentroidsSource::Scan(std::span<const TrainingRange> ranges,
                                 ScanSink sink) {
  ScratchVector<doc_id_t> docs;
  docs.reserve(STANDARD_VECTOR_SIZE);
  std::vector<float> rows;
  StreamRowBatches(_column, ranges, _ctx,
                   [&](uint64_t first, duckdb::idx_t n, const float* data,
                       const duckdb::ValidityMask& mask) {
                     if (!_normalize && mask.CheckAllValid(n)) {
                       docs.resize(n);
                       absl::c_iota(docs, static_cast<doc_id_t>(first));
                       sink(docs, {data, n * _d});
                       return;
                     }
                     docs.clear();
                     rows.clear();
                     rows.reserve(n * _d);
                     for (duckdb::idx_t k = 0; k < n; ++k) {
                       if (!mask.RowIsValid(k)) {
                         continue;
                       }
                       docs.push_back(static_cast<doc_id_t>(first + k));
                       const float* v = data + static_cast<size_t>(k) * _d;
                       rows.insert(rows.end(), v, v + _d);
                     }
                     if (docs.empty()) {
                       return;
                     }
                     if (_normalize) {
                       NormalizeRows(rows.data(), docs.size(), _d);
                     }
                     sink(docs, rows);
                   });
}

void ColumnCentroidsSource::Gather(std::span<const doc_id_t> docs,
                                   std::span<float> rows) {
  SDB_ASSERT(rows.size() == docs.size() * _d);
  GatherRowBatches(
    _column, docs, _ctx, [&](size_t first, size_t n, const float* data) {
      std::memcpy(rows.data() + first * _d, data, n * _d * sizeof(float));
    });
  if (_normalize) {
    NormalizeRows(rows.data(), docs.size(), _d);
  }
}

size_t ColumnCentroidsSource::Sample(std::span<float> rows) {
  const size_t n =
    GatherTrainingSample(_column, _rows, _d, _ctx, rows, kTrainSeed);
  if (_normalize) {
    NormalizeRows(rows.data(), n, _d);
  }
  return n;
}

CentroidsBuilder CentroidsBuilder::Create(CentroidsSource& source, size_t rows,
                                          VectorMetric metric, uint32_t d,
                                          const CentroidsBuildParams& params,
                                          duckdb::BufferManager* buffers,
                                          CellSink sink) {
  CentroidsBuilder builder;
  builder._metric = metric;
  builder._d = d;
  BuildContext ctx{
    .source = source,
    .settings = MakeSettings(params, metric, d, buffers),
    .sink = sink,
  };
  if (ctx.settings.IsLeaf(rows)) {
    std::vector<doc_id_t> docs;
    source.Scan({{0, rows}},
                [&](std::span<const doc_id_t> batch, std::span<const float>) {
                  docs.insert(docs.end(), batch.begin(), batch.end());
                });
    builder.BuildCell(ctx, kNoParent, std::move(docs));
    builder.Finish();
    return builder;
  }

  const size_t k = ctx.settings.Fanout(rows);
  size_t n_train =
    params.sample_factor > 0
      ? static_cast<size_t>(params.sample_factor * static_cast<double>(rows))
      : k * kTrainPointsPerCentroid;
  n_train = std::clamp(n_train, k, rows);
  auto centroids = [&] {
    if (params.training != EMeansTraining::Fixed) {
      return TrainStream(
        ctx.settings, rows, n_train, k, d,
        [&](std::span<const TrainingRange> ranges, EMeansSink sink) {
          source.Scan(ranges,
                      [&](std::span<const doc_id_t>,
                          std::span<const float> batch) { sink(batch); });
        });
    }
    CellBuffer sample{buffers, std::min(n_train, ctx.settings.cell_rows) * d};
    const size_t sampled = source.Sample(sample.Rows());
    return TrainNode(ctx.settings, sample.Rows().first(sampled * d), k, d,
                     builder._rotation);
  }();
  std::vector<std::vector<doc_id_t>> cells(centroids.size() / d);
  if (!cells.empty()) {
    std::vector<float> batch;
    std::vector<size_t> ids;
    std::vector<size_t> perm;
    source.Scan({{0, rows}}, [&](std::span<const doc_id_t> docs,
                                 std::span<const float> batch_rows) {
      batch.assign(batch_rows.begin(), batch_rows.end());
      ids.resize(docs.size());
      perm.resize(docs.size());
      absl::c_iota(perm, size_t{0});
      AssignNearestGrouped(metric, centroids, d, batch, ids, perm);
      for (size_t j = 0; j < docs.size(); ++j) {
        cells[ids[j]].push_back(docs[perm[j]]);
      }
    });
  }
  builder.Split(ctx, kNoParent, std::move(centroids), std::move(cells));
  builder.Finish();
  return builder;
}

void CentroidsBuilder::Split(BuildContext& ctx, size_t parent,
                             std::vector<float> centroids,
                             std::vector<std::vector<doc_id_t>> cells) {
  size_t kept = 0;
  for (size_t c = 0; c < cells.size(); ++c) {
    if (cells[c].empty()) {
      continue;
    }
    if (kept != c) {
      std::copy_n(centroids.begin() + c * _d, _d,
                  centroids.begin() + kept * _d);
      cells[kept] = std::move(cells[c]);
    }
    ++kept;
  }
  centroids.resize(kept * _d);
  cells.resize(kept);
  if (kept == 0) {
    return;
  }
  if (kept == 1) {
    if (parent == kNoParent && cells.front().size() <= ctx.settings.cell_rows) {
      BuildCell(ctx, kNoParent, std::move(cells.front()));
      return;
    }
    auto docs = std::move(cells.front());
    const size_t n = docs.size();
    const size_t k = std::min(n, ctx.settings.Fanout(n));
    const size_t chunk = (n + k - 1) / k;
    cells.assign((n + chunk - 1) / chunk, {});
    for (size_t i = 0; i < n; ++i) {
      cells[i / chunk].push_back(docs[i]);
    }
    centroids.resize(cells.size() * _d);
    for (size_t c = 1; c < cells.size(); ++c) {
      std::copy_n(centroids.begin(), _d, centroids.begin() + c * _d);
    }
  }
  const size_t node = _nodes.size();
  if (parent != kNoParent) {
    _nodes[parent].children.push_back(node);
  }
  _nodes.push_back(Node{.centroids = std::move(centroids)});
  for (auto& cell : cells) {
    Partition(ctx, node, std::move(cell));
  }
}

void CentroidsBuilder::Partition(BuildContext& ctx, size_t parent,
                                 std::vector<doc_id_t> docs) {
  const size_t n = docs.size();
  if (n <= ctx.settings.cell_rows || ctx.settings.IsLeaf(n)) {
    BuildCell(ctx, parent, std::move(docs));
    return;
  }
  const size_t k = ctx.settings.Fanout(n);
  auto centroids = [&] {
    const size_t cap = k * kTrainPointsPerCentroid;
    if (ctx.settings.training != EMeansTraining::Fixed) {
      const size_t batch =
        std::min<size_t>(STANDARD_VECTOR_SIZE, ctx.settings.cell_rows);
      CellBuffer scratch{ctx.settings.buffers, batch * _d};
      return TrainStream(
        ctx.settings, n, cap, k, _d,
        [&](std::span<const TrainingRange> ranges, EMeansSink sink) {
          for (const auto [first, count] : ranges) {
            for (size_t i = 0; i < count; i += batch) {
              const size_t take = std::min(batch, count - i);
              auto values = scratch.Rows().first(take * _d);
              ctx.source.Gather(std::span{docs}.subspan(first + i, take),
                                values);
              sink(values);
            }
          }
        });
    }
    const size_t m = std::min(cap, ctx.settings.cell_rows);
    ScratchVector<doc_id_t> picked(m);
    for (size_t i = 0; i < m; ++i) {
      picked[i] = docs[i * n / m];
    }
    CellBuffer sample{ctx.settings.buffers, m * _d};
    ctx.source.Gather(picked, sample.Rows());
    return TrainNode(ctx.settings, sample.Rows(), k, _d, _rotation);
  }();
  std::vector<std::vector<doc_id_t>> cells(centroids.size() / _d);
  {
    const size_t chunk_rows = ctx.settings.cell_rows;
    CellBuffer chunk{ctx.settings.buffers, chunk_rows * _d};
    std::vector<size_t> ids(chunk_rows);
    std::vector<size_t> perm(chunk_rows);
    for (size_t b = 0; b < n; b += chunk_rows) {
      const size_t m = std::min(chunk_rows, n - b);
      const auto rows = chunk.Rows().first(m * _d);
      ctx.source.Gather(std::span{docs}.subspan(b, m), rows);
      const auto order = std::span{perm}.first(m);
      absl::c_iota(order, size_t{0});
      AssignNearestGrouped(_metric, centroids, _d, rows,
                           std::span{ids}.first(m), order);
      for (size_t j = 0; j < m; ++j) {
        cells[ids[j]].push_back(docs[b + order[j]]);
      }
    }
  }
  docs = {};
  Split(ctx, parent, std::move(centroids), std::move(cells));
}

void CentroidsBuilder::BuildCell(BuildContext& ctx, size_t parent,
                                 std::vector<doc_id_t> docs) {
  const size_t n = docs.size();
  CellBuffer buffer{ctx.settings.buffers, n * _d};
  const auto rows = buffer.Rows();
  ctx.source.Gather(docs, rows);
  std::vector<size_t> ids(n);
  std::vector<size_t> perm(n);
  absl::c_iota(perm, size_t{0});
  std::vector<CentroidsLeafRows> leaves;
  Build(_nodes, rows, _d, ids, perm, ctx.settings, parent, _rotation, leaves);
  for (const auto& leaf : leaves) {
    if (leaf.count != 0) {
      Recenter(
        std::span{_nodes[leaf.node].centroids}.subspan(leaf.slot * _d, _d),
        rows.subspan(leaf.first * _d, leaf.count * _d), _d, _metric);
    }
  }
  std::vector<doc_id_t> ordered(n);
  for (size_t p = 0; p < n; ++p) {
    ordered[p] = docs[perm[p]];
  }
  ctx.sink(*this, rows, ordered, leaves);
}

std::span<const float> CentroidsBuilder::ClusterCentroid(
  size_t id) const noexcept {
  const auto node = static_cast<size_t>(absl::c_upper_bound(_row_bases, id) -
                                        _row_bases.begin() - 1);
  return std::span{_nodes[node].centroids}.subspan((id - _row_bases[node]) * _d,
                                                   _d);
}

void CentroidsBuilder::Finish() {
  std::vector<size_t> order;
  order.reserve(_nodes.size());
  if (!_nodes.empty()) {
    order.push_back(0);
  }
  for (size_t i = 0; i < order.size(); ++i) {
    for (const size_t child : _nodes[order[i]].children) {
      if (child != 0) {
        order.push_back(child);
      }
    }
  }
  SDB_ASSERT(order.size() == _nodes.size());
  _remap.assign(_nodes.size(), 0);
  std::vector<Node> sorted;
  sorted.reserve(_nodes.size());
  for (size_t i = 0; i < order.size(); ++i) {
    _remap[order[i]] = i;
    sorted.emplace_back(std::move(_nodes[order[i]]));
  }
  for (auto& node : sorted) {
    for (auto& child : node.children) {
      if (child != 0) {
        child = _remap[child];
      }
    }
  }
  _nodes = std::move(sorted);
  _rotation = {};
  CountLeafs(_nodes);
  _n_rows = 0;
  _row_bases.resize(_nodes.size());
  for (size_t j = 0; j < _nodes.size(); ++j) {
    _row_bases[j] = _n_rows;
    _n_rows += _nodes[j].Rows(_d);
  }
}

IvfMeta CentroidsBuilder::Serialize(duckdb::WriteStream& out) const {
  IvfMeta meta{.offset = out.Position(), .d = _d, .metric = _metric};
  if (_nodes.empty()) {
    return meta;
  }

  std::vector<size_t> depth(_nodes.size(), 0);
  for (size_t j = 0; j < _nodes.size(); ++j) {
    SDB_ASSERT(_nodes[j].children.size() == _nodes[j].Rows(_d));
    for (const size_t child : _nodes[j].children) {
      if (child != 0) {
        SDB_ASSERT(child > j);
        depth[child] = depth[j] + 1;
      }
    }
  }

  struct Layer {
    size_t first;
    size_t last;
    size_t rows;
  };
  std::vector<Layer> layers;
  for (size_t first = 0; first < _nodes.size();) {
    Layer layer{.first = first, .last = first, .rows = 0};
    while (layer.last < _nodes.size() && depth[layer.last] == depth[first]) {
      layer.rows += _nodes[layer.last].Rows(_d);
      ++layer.last;
    }
    first = layer.last;
    layers.emplace_back(layer);
  }

  meta.level = static_cast<uint32_t>(layers.size() - 1);
  std::vector<size_t> offsets;
  for (size_t p = 0; p < layers.size(); ++p) {
    if (p == 1) {
      meta.size = out.Position() - meta.offset;
    }
    const auto& layer = layers[p];
    out.Write<uint64_t>(layer.rows);
    LayerLayout::PadBody(out);
    for (size_t j = layer.first; j < layer.last; ++j) {
      out.WriteData(
        reinterpret_cast<const byte_type*>(_nodes[j].centroids.data()),
        _nodes[j].centroids.size() * sizeof(float));
    }
    if (p + 1 == layers.size()) {
      break;
    }
    offsets.clear();
    offsets.reserve(layer.rows + 1);
    offsets.push_back(0);
    size_t running = 0;
    for (size_t j = layer.first; j < layer.last; ++j) {
      for (const size_t child : _nodes[j].children) {
        running += child == 0 ? 0 : _nodes[child].Rows(_d);
        offsets.push_back(running);
      }
    }
    SDB_ASSERT(offsets.size() == layer.rows + 1);
    SDB_ASSERT(running == layers[p + 1].rows);
    out.WriteData(reinterpret_cast<const byte_type*>(offsets.data()),
                  offsets.size() * sizeof(size_t));
  }
  if (layers.size() == 1) {
    meta.size = out.Position() - meta.offset;
  }
  return meta;
}

}  // namespace irs
