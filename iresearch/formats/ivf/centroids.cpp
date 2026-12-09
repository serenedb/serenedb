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

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/blas.hpp"
#include "iresearch/utils/math/shuffle.hpp"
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
constexpr size_t kTrainPointsPerLeaf = 64;
constexpr size_t kMaxTrainSample = 4ull * 1024 * 1024;
constexpr size_t kClusterIters = 15;
constexpr size_t kLeafClusterIters = 8;
constexpr size_t kClusterRedos = 1;
constexpr size_t kLayerRanges = 64;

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

std::vector<float> GatherTrainingSample(const ColumnReader& vector_column,
                                        uint64_t rows, uint32_t d,
                                        ReadContext& ctx, uint64_t n_train,
                                        uint32_t seed) {
  std::vector<float> sample(static_cast<size_t>(n_train) * d);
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
    StreamRowBatches(vector_column, rows, ctx, reservoir_sink);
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
  sample.resize(std::min<uint64_t>(seen, n_train) * d);
  KeepTrainableRows(sample, d);
  return sample;
}

struct BuildSettings {
  size_t posting_size;
  size_t max_fanout;
  VectorMetric metric;
  size_t niter;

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

auto BuildAndSplit(IvfBuildBackend& backend, std::span<float> data, size_t d,
                   std::span<size_t> ids, size_t n_clusters,
                   VectorMetric metric, size_t niter, const float* rotation) {
  auto centroids = TrainCentroids(
    backend, metric, data.data(), data.size() / d,
    static_cast<uint32_t>(n_clusters), static_cast<uint32_t>(d), kTrainSeed,
    static_cast<uint32_t>(niter), static_cast<uint32_t>(kClusterRedos),
    ClusteringAlgo::Auto, rotation);
  AssignNearestGrouped(backend, metric, centroids, d, data, ids);
  RemoveEmptyCentroids(centroids, ids, d);
  return centroids;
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

void Build(IvfBuildBackend& backend, std::vector<CentroidsBuilder::Node>& nodes,
           std::span<float> data, size_t d, std::span<size_t> ids,
           const BuildSettings& settings) {
  CpuIvfBuildBackend leaf_backend;
  std::vector<float> rotation;
  const auto rotation_for = [&](size_t n, size_t k) -> const float* {
    if (!UsesSuperKMeans(settings.metric, n, static_cast<uint32_t>(k),
                         static_cast<uint32_t>(d))) {
      return nullptr;
    }
    if (rotation.empty()) {
      rotation = MakeRotation(static_cast<uint32_t>(d), kTrainSeed);
    }
    return rotation.data();
  };
  struct CentroidsEntry {
    size_t parent;
    std::span<float> sample;
    std::span<size_t> ids;
  };
  std::deque<CentroidsEntry> centroids_build = {CentroidsEntry{
    .parent = std::numeric_limits<size_t>::max(),
    .sample = data,
    .ids = ids,
  }};

  while (!centroids_build.empty()) {
    const auto entry = centroids_build.front();
    size_t sample_size = entry.sample.size() / d;
    centroids_build.pop_front();
    if (settings.IsLeaf(sample_size)) {
      if (entry.parent < nodes.size()) {
        nodes[entry.parent].leafs++;
        nodes[entry.parent].children.emplace_back(0);
      } else if (sample_size > 0) {
        auto centroids = TrainCentroids(
          leaf_backend, settings.metric, entry.sample.data(), sample_size,
          /*k=*/1, static_cast<uint32_t>(d), kTrainSeed,
          static_cast<uint32_t>(kLeafClusterIters),
          static_cast<uint32_t>(kClusterRedos), ClusteringAlgo::Auto,
          rotation_for(sample_size, 1));
        nodes.emplace_back(CentroidsBuilder::Node{
          .centroids = std::move(centroids), .children = {0}, .leafs = 1});
      }
      // centroid from parent will route to this posting
      continue;
    }
    const size_t n_clusters = settings.Fanout(sample_size);
    auto centroids = BuildAndSplit(backend, entry.sample, d, entry.ids,
                                   n_clusters, settings.metric, settings.niter,
                                   rotation_for(sample_size, n_clusters));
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
      });
    });
  }
  for (size_t i = nodes.size(); i--;) {
    for (auto&& child : nodes[i].children) {
      if (child == 0) {
        continue;
      }
      nodes[i].leafs += nodes[child].leafs;
    }
  }
}

}  // namespace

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
  Resolve(_meta.metric, [&]<VectorMetric Metric> {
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

void CentroidsBuilder::BuildTree(IvfBuildBackend& backend,
                                 std::vector<float> sample, size_t leaf_size,
                                 size_t max_fanout) {
  BuildSettings settings{
    .posting_size = std::max<size_t>(1, leaf_size),
    .max_fanout = max_fanout,
    .metric = _metric,
    .niter = kClusterIters,
  };
  const size_t n = sample.size() / _d;
  std::vector<size_t> ids(n);
  if (_metric == VectorMetric::Cosine) {
    NormalizeRows(sample.data(), n, _d);
  }
  Build(backend, _nodes, sample, _d, ids, settings);
  _row_bases.resize(_nodes.size());
  for (size_t j = 0; j < _nodes.size(); ++j) {
    _row_bases[j] = _n_rows;
    _n_rows += _nodes[j].Rows(_d);
  }
}

CentroidsBuilder CentroidsBuilder::BuildFromSample(
  IvfBuildBackend& backend, std::vector<float> sample, uint32_t d,
  VectorMetric metric, size_t leaf_size, size_t max_fanout) {
  CentroidsBuilder builder;
  builder._metric = metric;
  builder._d = d;
  builder.BuildTree(backend, std::move(sample), leaf_size,
                    max_fanout != 0 ? max_fanout : kMaxFanout);
  return builder;
}

CentroidsBuilder CentroidsBuilder::Create(IvfBuildBackend& backend,
                                          const ColumnReader& vector_column,
                                          ReadContext& ctx, size_t rows,
                                          VectorMetric metric, uint32_t d,
                                          const CentroidsBuildParams& params) {
  const size_t t = params.posting_size;
  SDB_ASSERT(t > 0);

  size_t sample_size = params.sample_factor > 0
                         ? static_cast<size_t>(params.sample_factor * rows)
                         : (rows / t) * kTrainPointsPerLeaf;
  sample_size = std::max<size_t>(sample_size, params.min_train_sample);
  sample_size = std::min<size_t>(sample_size, kMaxTrainSample);
  sample_size = std::min<size_t>(sample_size, rows);

  const size_t tau =
    rows == 0
      ? t
      : std::max<size_t>(
          1, static_cast<size_t>(static_cast<double>(sample_size) / rows * t));
  auto sample =
    GatherTrainingSample(vector_column, rows, d, ctx, sample_size, kTrainSeed);
  return BuildFromSample(backend, std::move(sample), d, metric, tau,
                         params.max_fanout);
}

CentroidsBuilder CentroidsBuilder::CreateFromSample(
  IvfBuildBackend& backend, std::vector<float> sample, uint32_t d,
  VectorMetric metric, const CentroidsBuildParams& params) {
  SDB_ASSERT(params.posting_size > 0);
  return BuildFromSample(backend, std::move(sample), d, metric,
                         params.posting_size, params.max_fanout);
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

AssignedCentroids CentroidsBuilder::AssignCentroids(
  IvfBuildBackend& root_backend, std::span<float> data, size_t d,
  std::span<std::span<const float>> centroids_out) const {
  const size_t n = data.size() / d;
  AssignedCentroids result;
  result.ids.resize(n);
  result.perm.resize(n);
  absl::c_iota(result.perm, size_t{0});
  if (_nodes.empty()) {
    return result;
  }
  struct Range {
    size_t node;
    size_t start;
    size_t count;
  };
  CpuIvfBuildBackend cpu;
  std::vector<Range> pending{{.node = 0, .start = 0, .count = n}};
  while (!pending.empty()) {
    const auto [node_index, start, count] = pending.back();
    pending.pop_back();
    const auto& node = _nodes[node_index];
    const auto ids = std::span{result.ids}.subspan(start, count);
    AssignNearestGrouped(node_index == 0 ? root_backend : cpu, _metric,
                         node.centroids, d, data.subspan(start * d, count * d),
                         ids, std::span{result.perm}.subspan(start, count),
                         centroids_out.empty()
                           ? centroids_out
                           : centroids_out.subspan(start, count));
    ForEachGroup(ids, node.Rows(d),
                 [&](size_t i, size_t group_start, size_t group_count) {
                   if (node.children[i] == 0) {
                     absl::c_fill(ids.subspan(group_start, group_count),
                                  _row_bases[node_index] + i);
                     return;
                   }
                   pending.emplace_back(node.children[i], start + group_start,
                                        group_count);
                 });
  }
  return result;
}

}  // namespace irs
