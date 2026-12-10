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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstring>
#include <functional>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <limits>
#include <numeric>
#include <pcg_random.hpp>
#include <utility>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/ivf_reader.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shuffle.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {
namespace {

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

TrackedVector<float> GatherTrainingSample(const ColumnReader& vector_column,
                                          uint64_t rows, uint32_t d,
                                          ReadContext& ctx, uint64_t n_train,
                                          uint32_t seed,
                                          TrackedAllocator<> alloc) {
  TrackedVector<float> sample(static_cast<size_t>(n_train) * d, alloc);
  pcg32 rng{seed};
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
    TrackedVector<size_t> order(n_seg, alloc);
    std::iota(order.begin(), order.end(), size_t{0});
    pcg32 seg_rng{seed};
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

size_t RemoveEmptyCentroids(std::span<float> centroids, std::span<size_t> ids,
                            size_t d) {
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
  return kept;
}

size_t TrainNode(TrackedVector<float>& out, std::span<const float> sample,
                 size_t d, size_t k, VectorMetric metric, size_t niter,
                 const float* rotation) {
  const size_t first = out.size();
  const size_t n = sample.size() / d;
  out.resize(first + std::min(k, n) * d);
  const size_t built = TrainCentroidsInto(
    TrackedAllocator<>{out.get_allocator()}, metric, sample.data(), n,
    static_cast<uint32_t>(k), static_cast<uint32_t>(d), kTrainSeed,
    static_cast<uint32_t>(niter), static_cast<uint32_t>(kClusterRedos),
    ClusteringAlgo::Auto, rotation, std::span{out}.subspan(first));
  out.resize(first + built * d);
  return built;
}

size_t BuildAndSplit(TrackedVector<float>& out, std::span<float> data, size_t d,
                     std::span<size_t> ids, size_t n_clusters,
                     VectorMetric metric, size_t niter, const float* rotation) {
  const size_t first = out.size();
  TrainNode(out, data, d, n_clusters, metric, niter, rotation);
  const auto centroids = std::span{out}.subspan(first);
  AssignNearestGrouped(TrackedAllocator<>{out.get_allocator()}, metric,
                       centroids, d, data, ids);
  const size_t kept = RemoveEmptyCentroids(centroids, ids, d);
  out.resize(first + kept * d);
  return kept;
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

void Build(CentroidsBuilder::Nodes& nodes, std::span<float> data, size_t d,
           std::span<size_t> ids, const BuildSettings& settings) {
  const TrackedAllocator<> alloc{nodes.centroids.get_allocator()};
  TrackedVector<float> rotation{alloc};
  const auto rotation_for = [&](size_t n, size_t k) -> const float* {
    if (!UsesSuperKMeans(settings.metric, n, static_cast<uint32_t>(k),
                         static_cast<uint32_t>(d))) {
      return nullptr;
    }
    if (rotation.empty()) {
      rotation = MakeRotation(alloc, static_cast<uint32_t>(d), kTrainSeed);
    }
    return rotation.data();
  };
  constexpr size_t kRootSlot = std::numeric_limits<size_t>::max();
  struct CentroidsEntry {
    size_t slot;
    std::span<float> sample;
    std::span<size_t> ids;
  };
  const auto reserve_level = [&](std::span<const CentroidsEntry> level) {
    size_t rows = 0;
    size_t splits = 0;
    for (const auto& entry : level) {
      const size_t sample_size = entry.sample.size() / d;
      if (!settings.IsLeaf(sample_size)) {
        rows += settings.Fanout(sample_size);
        ++splits;
      } else if (entry.slot == kRootSlot && sample_size > 0) {
        ++rows;
        ++splits;
      }
    }
    nodes.centroids.reserve(nodes.centroids.size() + rows * d);
    nodes.children.reserve(nodes.children.size() + splits,
                           nodes.children.Values().size() + rows);
  };
  nodes.children.clear();
  TrackedVector<CentroidsEntry> level{alloc};
  TrackedVector<CentroidsEntry> next{alloc};
  level.push_back(CentroidsEntry{
    .slot = kRootSlot,
    .sample = data,
    .ids = ids,
  });

  for (; !level.empty(); level.swap(next), next.clear()) {
    reserve_level(level);
    for (const auto& entry : level) {
      const size_t sample_size = entry.sample.size() / d;
      if (settings.IsLeaf(sample_size)) {
        if (entry.slot == kRootSlot && sample_size > 0) {
          const size_t rows = TrainNode(
            nodes.centroids, entry.sample, d, /*k=*/1, settings.metric,
            kLeafClusterIters, rotation_for(sample_size, 1));
          absl::c_fill(nodes.children.AppendRow(rows), 0);
        }
        // centroid from parent will route to this posting
        continue;
      }
      const size_t n_clusters = settings.Fanout(sample_size);
      const size_t first = nodes.centroids.size();
      size_t n_built = BuildAndSplit(
        nodes.centroids, entry.sample, d, entry.ids, n_clusters,
        settings.metric, settings.niter, rotation_for(sample_size, n_clusters));

      if (n_built == 1) {
        nodes.centroids.resize(first + d * n_clusters);
        const auto centroids = std::span{nodes.centroids}.subspan(first);
        const auto c = centroids.first(d);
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

      if (entry.slot != kRootSlot) {
        nodes.children.Values()[entry.slot] = nodes.children.size();
      }
      const size_t first_row = nodes.children.Values().size();
      absl::c_fill(nodes.children.AppendRow(n_built), 0);
      ForEachGroup(entry.ids, n_built,
                   [&](size_t i, size_t start, size_t count) {
                     next.push_back(CentroidsEntry{
                       .slot = first_row + i,
                       .sample = entry.sample.subspan(start * d, count * d),
                       .ids = entry.ids.subspan(start, count),
                     });
                   });
    }
  }
}

}  // namespace

CentroidsNode CentroidsNode::Deserialize(duckdb::InputFileReader& in,
                                         size_t level, size_t d,
                                         TrackedAllocator<> alloc) {
  const auto layout = LayerLayout::Read(in, d);
  CentroidsNode node{level, d, alloc};
  node.size = layout.n_total;

  in.Seek(layout.CentroidPos(0, d));
  node.centroids.resize(node.size * d);
  if (node.size != 0) {
    in.ReadOnce(reinterpret_cast<byte_type*>(node.centroids.data()),
                node.size * sizeof(node.centroids[0]) * d);
  }

  if (level > 0) {
    node.child_offsets.resize(node.size + 1);
    in.Seek(layout.OffsetsPos(0));
    in.ReadOnce(reinterpret_cast<byte_type*>(node.child_offsets.data()),
                (node.size + 1) * sizeof(size_t));
    in.Seek(layout.FooterPos());
  }
  return node;
}

TrackedVector<CentroidsNodeView> CentroidsNode::ReadLayer(
  duckdb::InputFileReader& in, size_t level, size_t d,
  std::span<const size_t> starts, std::span<const size_t> sizes,
  LayerBuffers& bufs, size_t& n_total) {
  SDB_ASSERT(starts.size() == sizes.size());
  const auto layout = LayerLayout::Read(in, d);
  n_total = layout.n_total;
  TrackedVector<CentroidsNodeView> nodes{bufs.child_offsets.get_allocator()};
  nodes.reserve(starts.size());
  const auto& file = *in.File();
  if (!file.IsMapped()) {
    bufs.centroids.reserve(bufs.centroids.size() + starts.size());
  }
  containers::TrackedSmallVector<duckdb::FileRange, kLayerRanges> ranges{
    TrackedAllocator<duckdb::FileRange>{bufs.child_offsets.get_allocator()}};
  size_t offsets_size = 0;
  for (auto&& [start, size] : std::views::zip(starts, sizes)) {
    if (size == 0) {
      continue;
    }
    ranges.push_back({.offset = layout.CentroidPos(start, d),
                      .size = size * d * sizeof(float)});
    if (level > 0) {
      ranges.push_back({.offset = layout.OffsetsPos(start),
                        .size = (size + 1) * sizeof(size_t)});
      offsets_size += size + 1;
    }
  }
  file.Prefetch(ranges);
  bufs.child_offsets.resize(offsets_size);
  auto offsets = std::span{bufs.child_offsets};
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
      const auto off = offsets.first(size + 1);
      offsets = offsets.subspan(size + 1);
      in.Seek(layout.OffsetsPos(start));
      in.ReadData(reinterpret_cast<byte_type*>(off.data()), off.size_bytes());
      node.child_offsets = off;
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
                             const duckdb::InputFile& file,
                             TrackedAllocator<> alloc)
  : _meta{meta}, _field{field}, _file{file}, _alloc{alloc} {
  if (_meta.size == 0) {
    _root.Get([&] {
      CentroidsNode root{_meta.level, _meta.d, _alloc};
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
        return CentroidsNode::Deserialize(in, _meta.level, _meta.d, _alloc);
      });
  });
}

void CentroidsTree::Search(std::span<const float> query,
                           duckdb::InputFileReader& in, uint32_t nprobe,
                           TrackedVector<uint32_t>& out_ids,
                           TrackedVector<float>* out_centroids,
                           uint32_t beam) const {
  SDB_ASSERT(in.File().get() == &_file);
  const auto& root = Root();
  if (root.size == 0) {
    out_ids.push_back(0);
    return;
  }
  const auto width = beam != 0 ? beam : nprobe;
  if (root.level > 0) {
    in.Seek(_meta.offset + _meta.size);
  }
  const CentroidsNodeView root_view{
    .centroids = std::span<const float>{root.centroids},
    .child_offsets = std::span<const size_t>{root.child_offsets},
    .base = 0,
    .size = root.size};
  LayerBuffers bufs{out_ids.get_allocator()};
  TrackedVector<CentroidsNode::Candidate> leaves{out_ids.get_allocator()};
  Resolve(_meta.metric, [&]<VectorMetric Metric>() {
    CentroidsNode::Search<Metric>(query, in, width, root.level,
                                  std::span{&root_view, 1}, 0, root.size, bufs,
                                  leaves);
    const auto k = std::min<size_t>(nprobe, leaves.size());
    const auto mid = leaves.begin() + k;
    const auto by_dist_desc = [](const CentroidsNode::Candidate& l,
                                 const CentroidsNode::Candidate& r) {
      return l.dist > r.dist;
    };
    absl::c_nth_element(leaves, mid, by_dist_desc);
    std::sort(leaves.begin(), mid, by_dist_desc);
    out_ids.reserve(out_ids.size() + k);
    if (out_centroids) {
      out_centroids->reserve(out_centroids->size() + k * _meta.d);
    }
    for (auto it = leaves.begin(); it != mid; ++it) {
      out_ids.emplace_back(static_cast<uint32_t>(it->id));
      if (out_centroids) {
        out_centroids->append_range(it->centroid);
      }
    }
  });
}

void CentroidsBuilder::BuildTree(TrackedVector<float> sample, size_t leaf_size,
                                 size_t max_fanout) {
  BuildSettings settings{
    .posting_size = std::max<size_t>(1, leaf_size),
    .max_fanout = max_fanout,
    .metric = _metric,
    .niter = kClusterIters,
  };
  const size_t n = sample.size() / _d;
  TrackedVector<size_t> ids(n, sample.get_allocator());
  if (_metric == VectorMetric::Cosine) {
    NormalizeRows(sample.data(), n, _d);
  }
  Build(_nodes, sample, _d, ids, settings);
}

CentroidsBuilder CentroidsBuilder::BuildFromSample(TrackedVector<float> sample,
                                                   uint32_t d,
                                                   VectorMetric metric,
                                                   size_t leaf_size,
                                                   size_t max_fanout) {
  CentroidsBuilder builder{sample.get_allocator()};
  builder._metric = metric;
  builder._d = d;
  builder.BuildTree(std::move(sample), leaf_size,
                    max_fanout != 0 ? max_fanout : kMaxFanout);
  return builder;
}

CentroidsBuilder CentroidsBuilder::Create(const ColumnReader& vector_column,
                                          ReadContext& ctx, size_t rows,
                                          VectorMetric metric, uint32_t d,
                                          const CentroidsBuildParams& params,
                                          TrackedAllocator<> alloc) {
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
  auto sample = GatherTrainingSample(vector_column, rows, d, ctx, sample_size,
                                     kTrainSeed, alloc);
  return BuildFromSample(std::move(sample), d, metric, tau, params.max_fanout);
}

CentroidsBuilder CentroidsBuilder::CreateFromSample(
  TrackedVector<float> sample, uint32_t d, VectorMetric metric,
  const CentroidsBuildParams& params) {
  SDB_ASSERT(params.posting_size > 0);
  return BuildFromSample(std::move(sample), d, metric, params.posting_size,
                         params.max_fanout);
}

IvfMeta CentroidsBuilder::Serialize(duckdb::WriteStream& out) const {
  IvfMeta meta{.offset = out.Position(), .d = _d, .metric = _metric};
  if (_nodes.children.Values().empty()) {
    return meta;
  }

  SDB_ASSERT(_nodes.centroids.size() == _nodes.children.Values().size() * _d);
  const size_t n_nodes = _nodes.children.size();
  const TrackedAllocator<> alloc{_nodes.centroids.get_allocator()};
  TrackedVector<size_t> depth(n_nodes, 0, alloc);
  for (size_t j = 0; j < n_nodes; ++j) {
    for (const size_t child : Children(j)) {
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
  TrackedVector<Layer> layers{alloc};
  for (size_t first = 0; first < n_nodes;) {
    Layer layer{.first = first, .last = first, .rows = 0};
    while (layer.last < n_nodes && depth[layer.last] == depth[first]) {
      layer.rows += Rows(layer.last);
      ++layer.last;
    }
    first = layer.last;
    layers.emplace_back(layer);
  }

  meta.level = static_cast<uint32_t>(layers.size() - 1);
  TrackedVector<size_t> offsets{alloc};
  for (size_t p = 0; p < layers.size(); ++p) {
    if (p == 1) {
      meta.size = out.Position() - meta.offset;
    }
    const auto& layer = layers[p];
    const size_t first_row = _nodes.children.Begin(layer.first);
    out.Write<uint64_t>(layer.rows);
    LayerLayout::PadBody(out);
    const auto centroids =
      std::span{_nodes.centroids}.subspan(first_row * _d, layer.rows * _d);
    out.WriteData(reinterpret_cast<const byte_type*>(centroids.data()),
                  centroids.size_bytes());
    if (p + 1 == layers.size()) {
      break;
    }
    offsets.clear();
    offsets.reserve(layer.rows + 1);
    offsets.push_back(0);
    size_t running = 0;
    for (const size_t child :
         _nodes.children.Values().subspan(first_row, layer.rows)) {
      running += child == 0 ? 0 : Rows(child);
      offsets.push_back(running);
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

void CentroidsBuilder::AssignCentroidsImpl(
  size_t node_index, std::span<float> data, size_t d, std::span<size_t> ids,
  std::span<size_t> perm,
  std::span<std::span<const float>> centroids_out) const {
  const auto children = Children(node_index);
  AssignNearestGrouped(_nodes.centroids.get_allocator(), _metric,
                       Centroids(node_index), d, data, ids, perm,
                       centroids_out);
  ForEachGroup(ids, children.size(), [&](size_t i, size_t start, size_t count) {
    if (children[i] == 0) {
      absl::c_fill(ids.subspan(start, count),
                   _nodes.children.Begin(node_index) + i);
      return;
    }
    AssignCentroidsImpl(children[i], data.subspan(start * d, count * d), d,
                        ids.subspan(start, count),
                        perm.empty() ? perm : perm.subspan(start, count),
                        centroids_out.empty()
                          ? centroids_out
                          : centroids_out.subspan(start, count));
  });
}

AssignedCentroids CentroidsBuilder::AssignCentroids(
  std::span<float> data, size_t d,
  std::span<std::span<const float>> centroids_out) const {
  const size_t n = data.size() / d;
  AssignedCentroids result{
    .ids = TrackedVector<size_t>(n, _nodes.centroids.get_allocator()),
    .perm = TrackedVector<size_t>(n, _nodes.centroids.get_allocator()),
  };
  absl::c_iota(result.perm, size_t{0});
  if (_nodes.children.Values().empty()) {
    return result;
  }
  AssignCentroidsImpl(0, data, d, result.ids, result.perm, centroids_out);
  return result;
}

}  // namespace irs
