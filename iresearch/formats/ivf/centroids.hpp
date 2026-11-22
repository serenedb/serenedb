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

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <span>
#include <vector>

#include "iresearch/formats/index_meta.hpp"
#include "iresearch/formats/ivf/ivf_cuda.hpp"
#include "iresearch/formats/vector_distance.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace irs {

class ColumnReader;
class ReadContext;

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
  std::vector<float> norms;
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
};

class CentroidsBuilder;

struct CentroidProbe {
  uint32_t cluster;
  uint32_t query;
  float score;
  const float* centroid;
};

struct BatchRoutes {
  std::vector<LayerBuffers> layers;
  std::vector<CentroidProbe> probes;
};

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

  void SearchBatch(std::span<const float> queries, duckdb::InputFileReader& in,
                   uint32_t nprobe, uint32_t beam, BatchRoutes& out) const;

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

struct AssignedCentroids {
  std::vector<size_t> ids;
  std::vector<size_t> perm;
};

struct CentroidsBuildParams {
  size_t posting_size = 0;
  size_t max_fanout = 0;
  double sample_factor = 0;
  uint64_t min_train_sample = 0;
  IvfCudaIndex* assignment = nullptr;
  std::chrono::steady_clock::duration* training_time = nullptr;
};

class CentroidsBuilder {
 public:
  struct Node {
    std::vector<float> centroids;
    std::vector<size_t> children;
    size_t leafs = 0;

    size_t Rows(size_t d) const noexcept { return centroids.size() / d; }
  };

  CentroidsBuilder() = default;

  static CentroidsBuilder Create(const ColumnReader& vector_column,
                                 ReadContext& ctx, size_t rows,
                                 VectorMetric metric, uint32_t d,
                                 const CentroidsBuildParams& params = {});

  static CentroidsBuilder CreateFromSample(
    std::vector<float> sample, uint32_t d, VectorMetric metric,
    const CentroidsBuildParams& params = {});

  IvfMeta Serialize(duckdb::WriteStream& out) const;

  AssignedCentroids AssignCentroids(
    std::span<float> data, size_t d,
    std::span<std::span<const float>> centroids_out = {},
    IvfCudaIndex* root_assignment = nullptr) const;

  size_t NumClusters() const noexcept { return _nodes.empty() ? 1 : _n_rows; }

 private:
  static CentroidsBuilder BuildFromSample(std::vector<float> sample, uint32_t d,
                                          VectorMetric metric, size_t leaf_size,
                                          size_t max_fanout,
                                          IvfCudaIndex* assignment);

  void BuildTree(std::vector<float> sample, size_t leaf_size, size_t max_fanout,
                 IvfCudaIndex* assignment);

  void AssignCentroidsImpl(size_t node_index, std::span<float> data, size_t d,
                           std::span<size_t> ids, std::span<size_t> perm,
                           std::span<std::span<const float>> centroids_out,
                           IvfCudaIndex* assignment) const;

  std::vector<Node> _nodes;
  std::vector<size_t> _row_bases;
  VectorMetric _metric = VectorMetric::L2Sqr;
  uint32_t _d = 0;
  size_t _n_rows = 0;
};

}  // namespace irs
