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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <vector>

#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/index/vector_distance.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/lazy.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

struct IvfMeta {
  uint64_t offset = 0;
  uint64_t size = 0;
  uint64_t stats = 0;
  uint32_t d = 0;
  VectorMetric metric = VectorMetric::L2Sqr;
  uint32_t level = 0;
};

struct CentroidsNodeView {
  std::span<const float> centroids;
  std::span<const size_t> child_offsets;
  size_t base;
  size_t size;
};

struct LayerBuffers {
  std::vector<duckdb::FilePin> centroids;
  std::vector<std::vector<size_t>> child_offsets;
};

struct CentroidsNode {
  std::vector<float> centroids;
  std::vector<size_t> child_offsets;
  size_t size;
  size_t level;
  size_t d;

  CentroidsNode(size_t level, size_t d) : level{level}, d{d} {}

  struct Candidate {
    float dist;
    size_t id;
    std::span<const float> centroid;
  };

  static std::vector<CentroidsNode> Deserialize(duckdb::InputFileReader& in,
                                                size_t level, size_t d,
                                                std::span<const size_t> starts,
                                                std::span<const size_t> sizes);
  void Serialize(duckdb::WriteStream& out) const;

  static std::vector<CentroidsNodeView> ReadLayer(
    duckdb::InputFileReader& in, size_t level, size_t d,
    std::span<const size_t> starts, std::span<const size_t> sizes,
    LayerBuffers& bufs, size_t& n_total);

  template<VectorMetric Metric>
  static void Search(std::span<const float> query, duckdb::InputFileReader& in,
                     uint32_t beam, size_t level,
                     std::span<const CentroidsNodeView> nodes,
                     size_t layer_base, size_t layer_total,
                     std::vector<LayerBuffers>& layers,
                     std::vector<Candidate>& leaves) {
    SDB_ASSERT(!nodes.empty());
    const auto d = query.size();
    const float* q = query.data();

    struct Scored {
      float dist;
      size_t start;
      size_t count;
    };
    std::vector<size_t> starts, sizes;
    std::vector<Scored> scored;
    for (const auto& node : nodes) {
      for (size_t i = 0; i < node.size; ++i) {
        const auto centroid = node.centroids.subspan(i * d, d);
        const float dist = ComputeDistance<Metric>(q, centroid.data(), d);
        const bool is_leaf =
          level == 0 || node.child_offsets[i + 1] == node.child_offsets[i];
        if (is_leaf) {
          leaves.emplace_back(dist, layer_base + node.base + i, centroid);
        } else {
          scored.push_back({dist, node.child_offsets[i],
                            node.child_offsets[i + 1] - node.child_offsets[i]});
        }
      }
    }
    const auto k = std::min<size_t>(beam, scored.size());
    const auto mid = scored.begin() + k;
    const auto by_dist_desc = [](const Scored& l, const Scored& r) {
      return l.dist > r.dist;
    };
    absl::c_nth_element(scored, mid, by_dist_desc);
    std::sort(scored.begin(), mid, by_dist_desc);
    for (auto it = scored.begin(); it != mid; ++it) {
      starts.emplace_back(it->start);
      sizes.emplace_back(it->count);
    }
    if (level == 0 || starts.empty()) {
      return;
    }
    size_t n_total = 0;
    auto next = CentroidsNode::ReadLayer(in, level - 1, d, starts, sizes,
                                         layers.emplace_back(), n_total);
    Search<Metric>(query, in, beam, level - 1, next, layer_base + layer_total,
                   n_total, layers, leaves);
  }
};

class CentroidsBuilder;

class CentroidsTree {
 public:
  CentroidsTree(const IvfMeta& meta, field_id field,
                const duckdb::InputFile& file);

  CentroidsTree(const CentroidsTree&) = delete;
  CentroidsTree& operator=(const CentroidsTree&) = delete;

  const CentroidsNode& Root() const;

  void Search(std::span<const float> query, duckdb::InputFileReader& in,
              uint32_t nprobe, std::vector<uint32_t>& out_ids,
              std::vector<float>* out_centroids, uint32_t beam = 0) const;

  const duckdb::InputFile& File() const noexcept { return _file; }
  size_t Dim() const noexcept { return _meta.d; }
  bool Empty() const noexcept { return _meta.d == 0; }
  size_t Levels() const noexcept { return size_t{_meta.level} + 1; }
  uint64_t QuantStatsOffset() const noexcept { return _meta.stats; }

 private:
  IvfMeta _meta;
  field_id _field;
  const duckdb::InputFile& _file;
  Lazy<CentroidsNode> _root;
};

struct CentroidsLeafRows {
  size_t node;
  size_t slot;
  size_t first;
  size_t count;
};

enum class EMeansTraining : uint8_t {
  Fixed,
  Fresh,
  Full,
};

struct CentroidsBuildParams {
  size_t posting_size = 0;
  size_t max_fanout = 0;
  double sample_factor = 0;
  size_t cell_bytes = 0;
  ClusteringAlgo algo = ClusteringAlgo::Auto;
  EMeansTraining training = EMeansTraining::Fixed;
  size_t niter = 0;
};

class CentroidsSource {
 public:
  using ScanSink = absl::FunctionRef<void(std::span<const doc_id_t> docs,
                                          std::span<const float> rows)>;

  virtual ~CentroidsSource() = default;

  virtual void Scan(std::span<const TrainingRange> ranges, ScanSink sink) = 0;
  virtual void Gather(std::span<const doc_id_t> docs,
                      std::span<float> rows) = 0;
  virtual size_t Sample(std::span<float> rows) = 0;
};

class ColumnCentroidsSource final : public CentroidsSource {
 public:
  ColumnCentroidsSource(const ColumnReader& column, ReadContext& ctx,
                        uint64_t rows, bool normalize);

  void Scan(std::span<const TrainingRange> ranges, ScanSink sink) final;
  void Gather(std::span<const doc_id_t> docs, std::span<float> rows) final;
  size_t Sample(std::span<float> rows) final;

 private:
  const ColumnReader& _column;
  ReadContext& _ctx;
  uint64_t _rows;
  uint32_t _d;
  bool _normalize;
};

class CentroidsBuilder {
 public:
  struct Node {
    std::vector<float> centroids;
    std::vector<size_t> children;
    size_t leafs = 0;

    size_t Rows(size_t d) const noexcept { return centroids.size() / d; }
  };

  using CellSink = absl::FunctionRef<void(
    const CentroidsBuilder& builder, std::span<const float> rows,
    std::span<const doc_id_t> docs, std::span<const CentroidsLeafRows> leaves)>;

  CentroidsBuilder() = default;

  static CentroidsBuilder Create(CentroidsSource& source, size_t rows,
                                 VectorMetric metric, uint32_t d,
                                 const CentroidsBuildParams& params,
                                 duckdb::BufferManager* buffers, CellSink sink);

  std::span<const float> NodeRow(size_t node, size_t slot) const noexcept {
    return std::span{_nodes[node].centroids}.subspan(slot * _d, _d);
  }

  size_t ClusterId(size_t node, size_t slot) const noexcept {
    return _row_bases[_remap[node]] + slot;
  }

  std::span<const float> ClusterCentroid(size_t id) const noexcept;

  IvfMeta Serialize(duckdb::WriteStream& out) const;

  size_t NumClusters() const noexcept { return _nodes.empty() ? 1 : _n_rows; }

 private:
  struct BuildContext;

  void Split(BuildContext& ctx, size_t parent, std::vector<float> centroids,
             std::vector<std::vector<doc_id_t>> cells);
  void Partition(BuildContext& ctx, size_t parent, std::vector<doc_id_t> docs);
  void BuildCell(BuildContext& ctx, size_t parent, std::vector<doc_id_t> docs);
  void Finish();

  std::vector<Node> _nodes;
  std::vector<size_t> _row_bases;
  std::vector<size_t> _remap;
  std::vector<float> _rotation;
  VectorMetric _metric = VectorMetric::L2Sqr;
  uint32_t _d = 0;
  size_t _n_rows = 0;
};

}  // namespace irs
