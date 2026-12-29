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
#include <cmath>
#include <cstring>
#include <limits>
#include <numeric>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/clustering.hpp"
#include "iresearch/formats/ivf/reader.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/array.hpp"
#include "tests/iresearch/formats/ivf/memory_centroids_source.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/memory_output.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

using namespace irs;

namespace {

IvfMeta WriteTree(duckdb::WriteStream& out, VectorMetric metric, uint32_t d,
                  std::span<const CentroidsNode> nodes) {
  IvfMeta meta{.offset = out.Position(),
               .d = d,
               .metric = metric,
               .level = static_cast<uint32_t>(nodes.front().level)};
  nodes.front().Serialize(out);
  meta.size = out.Position() - meta.offset;
  for (const auto& node : nodes.subspan(1)) {
    node.Serialize(out);
  }
  return meta;
}

// n_clusters well-separated blobs on a lattice, per_cluster points each with a
// tiny deterministic jitter. Returns row-major [n_clusters*per_cluster, d].
std::vector<float> MakeClusters(uint32_t d, size_t n_clusters,
                                size_t per_cluster) {
  std::mt19937 rng{123};
  std::uniform_real_distribution<float> jitter{-0.05f, 0.05f};
  std::vector<float> data;
  data.reserve(n_clusters * per_cluster * d);
  for (size_t c = 0; c < n_clusters; ++c) {
    for (size_t p = 0; p < per_cluster; ++p) {
      for (uint32_t j = 0; j < d; ++j) {
        // Clusters 1000 apart per dim-slot so routing is unambiguous.
        const float center = static_cast<float>((c >> j) & 0xf) * 1000.f;
        data.push_back(center + jitter(rng));
      }
    }
  }
  return data;
}

// n_clusters (<= d) direction-separated blobs: cluster c is dominant along axis
// c (value 100) with tiny positive noise, so every vector is far from the
// origin and normalizes to a distinct, well-separated direction -- the cosine
// analogue of MakeClusters (which places a blob at the origin, degenerate under
// cosine).
std::vector<float> MakeDirClusters(uint32_t d, size_t n_clusters,
                                   size_t per_cluster) {
  std::mt19937 rng{123};
  std::uniform_real_distribution<float> noise{0.f, 0.5f};
  std::vector<float> data;
  data.reserve(n_clusters * per_cluster * d);
  for (size_t c = 0; c < n_clusters; ++c) {
    for (size_t p = 0; p < per_cluster; ++p) {
      for (uint32_t j = 0; j < d; ++j) {
        data.push_back((j == c % d ? 100.f : 0.f) + noise(rng));
      }
    }
  }
  return data;
}

CentroidsBuildParams DeepParams() {
  return {
    .posting_size = 4,
    .max_fanout = 4,
  };
}

void WriteVectorColumn(const ::tests::IndexDir& dir, field_id id, uint32_t d,
                       std::span<const float> data) {
  const uint64_t n = data.size() / d;
  const auto atype = duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, d);
  ColWriter w{dir.Tracker("seg")};
  auto& cw = w.OpenColumn(id, atype, {.row_group_size = 4096});
  uint64_t pos = 0;
  while (pos < n) {
    const auto take = std::min<duckdb::idx_t>(n - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector v{atype, STANDARD_VECTOR_SIZE};
    auto& child = duckdb::ArrayVector::GetChildMutable(v);
    auto* cd = duckdb::FlatVector::GetDataMutable<float>(child);
    auto& av = duckdb::FlatVector::ValidityMutable(v);
    auto& cv = duckdb::FlatVector::ValidityMutable(child);
    av.Reset(STANDARD_VECTOR_SIZE);
    cv.Reset(STANDARD_VECTOR_SIZE * d);
    for (duckdb::idx_t k = 0; k < take; ++k) {
      const uint64_t g = pos + k;
      for (uint32_t i = 0; i < d; ++i) {
        cd[k * d + i] = data[g * d + i];
      }
    }
    duckdb::FlatVector::SetSize(v, take);
    cw.Append(v, take);
    pos += take;
  }
  w.Commit(0);
  dir.Seal("seg", *w.TakeReader());
}

std::vector<float> MakeRowMajor(uint32_t d, uint64_t n) {
  std::vector<float> data(n * d);
  for (uint64_t g = 0; g < n; ++g) {
    for (uint32_t i = 0; i < d; ++i) {
      data[g * d + i] = static_cast<float>(g * d + i);
    }
  }
  return data;
}

size_t BuiltRootSize(const CentroidsBuilder& builder) {
  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  return CentroidsTree{meta, 0, *input}.Root().size;
}

void ExpectQueriesRouteToTrueNn(const CentroidsBuilder& builder,
                                std::span<const size_t> row_cluster,
                                std::span<const float> data, uint32_t d) {
  const size_t n = data.size() / d;
  ASSERT_EQ(row_cluster.size(), n);

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  for (size_t q = 0; q < n; ++q) {
    const std::span<const float> query{data.data() + q * d, d};

    size_t nn = 0;
    float best = std::numeric_limits<float>::max();
    for (size_t r = 0; r < n; ++r) {
      float dist = 0.f;
      for (uint32_t i = 0; i < d; ++i) {
        const float diff = data[r * d + i] - query[i];
        dist += diff * diff;
      }
      if (dist < best) {
        best = dist;
        nn = r;
      }
    }

    std::vector<uint32_t> ids;
    tree.Search(query, in, /*nprobe=*/8, ids, nullptr);
    ASSERT_FALSE(ids.empty()) << "query " << q;
    const bool hit =
      std::find(ids.begin(), ids.end(),
                static_cast<uint32_t>(row_cluster[nn])) != ids.end();
    EXPECT_TRUE(hit) << "query " << q << " nn " << nn;
  }
}

// Build a genuine multi-level tree from in-memory rows, then assert that the
// on-disk tree (Serialize -> Deserialize -> Search) routes every row to the
// exact leaf id the build put it in.
TEST(centroids_builder_test, multilevel_build_search_id_consistency) {
  constexpr uint32_t d = 4;
  // per_cluster (3) <= posting_size (4): each well-separated blob lands in its
  // own leaf, so greedy build-descent and beam search route identically.
  const auto data = MakeClusters(d, /*n_clusters=*/64, /*per_cluster=*/3);
  const size_t n = data.size() / d;

  const auto built =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, DeepParams());
  const auto& builder = built.builder;
  const auto& build_id = built.cluster;
  const size_t n_clusters = builder.NumClusters();
  for (const size_t id : build_id) {
    EXPECT_LT(id, n_clusters);
  }

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  for (size_t i = 0; i < n; ++i) {
    const std::span<const float> q{data.data() + i * d, d};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u) << "row " << i;
    EXPECT_EQ(ids[0], build_id[i]) << "row " << i;
  }
}

TEST(centroids_builder_test, root_is_read_from_the_index_file) {
  constexpr uint32_t d = 4;
  const auto data = MakeClusters(d, /*n_clusters=*/64, /*per_cluster=*/3);
  const auto builder =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, DeepParams()).builder;
  duckdb::MemoryStream file;
  file.Write<uint8_t>(1);
  const auto meta = builder.Serialize(file);
  const auto empty =
    tests::BuildCentroids({}, d, VectorMetric::L2Sqr, {.posting_size = 1024})
      .builder.Serialize(file);
  EXPECT_EQ(1, meta.offset);
  ASSERT_LT(0, meta.level);
  ASSERT_LT(0, meta.size);
  EXPECT_EQ(0, empty.size);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});

  const CentroidsTree tree{meta, 0, *input};
  const auto& root = tree.Root();
  EXPECT_EQ(meta.level, root.level);
  ASSERT_LT(0, root.size);
  EXPECT_EQ(root.size * d, root.centroids.size());
  EXPECT_EQ(root.size + 1, root.child_offsets.size());
  EXPECT_EQ(&root, &tree.Root());

  auto shorter = meta;
  --shorter.size;
  ASSERT_SQL_ERROR((CentroidsTree{shorter, 0, *input}.Root()),
                   ERRCODE_INDEX_CORRUPTED);

  const CentroidsTree empty_tree{empty, 0, *input};
  EXPECT_EQ(0, empty_tree.Root().size);
  EXPECT_EQ(1, empty_tree.Levels());
  EXPECT_EQ(d, empty_tree.Dim());
}

TEST(centroids_meta_test, an_unknown_metric_is_refused) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  dir.Seal("seg", [](duckdb::BinarySerializer& out) {
    out.WriteList(kSegIvf, "ivf", 1,
                  [](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
                    list.WriteObject([](duckdb::BinarySerializer& obj) {
                      obj.WriteProperty<uint64_t>(0, "id", 1);
                      obj.WriteProperty<uint64_t>(1, "offset", 0);
                      obj.WriteProperty<uint64_t>(2, "size", 0);
                      obj.WriteProperty<uint64_t>(3, "stats", 0);
                      obj.WriteProperty<uint32_t>(4, "d", 4);
                      obj.WriteProperty<uint8_t>(5, "metric", 200);
                      obj.WriteProperty<uint32_t>(6, "level", 0);
                    });
                  });
  });
  ASSERT_SQL_ERROR(dir.OpenIndex("seg"), ERRCODE_FEATURE_NOT_SUPPORTED);
}

TEST(centroids_builder_test, cluster_centroid_matches_search) {
  constexpr uint32_t d = 4;
  const auto data = MakeClusters(d, /*n_clusters=*/32, /*per_cluster=*/3);
  const size_t n = data.size() / d;

  const auto built =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, DeepParams());
  const auto& builder = built.builder;

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  for (size_t j = 0; j < n; ++j) {
    const auto centroid = builder.ClusterCentroid(built.cluster[j]);
    ASSERT_EQ(centroid.size(), d);
    const std::span<const float> q{data.data() + j * d, d};
    std::vector<uint32_t> ids;
    std::vector<float> cens;
    tree.Search(q, in, /*nprobe=*/1, ids, &cens);
    ASSERT_EQ(ids.size(), 1u);
    ASSERT_EQ(ids[0], built.cluster[j]);
    ASSERT_EQ(cens.size(), d);
    EXPECT_EQ(0, std::memcmp(cens.data(), centroid.data(), d * sizeof(float)));
  }
}

// A leaf hanging directly off an interior layer is encoded as a zero-size child
// window (child_offsets[i+1] == child_offsets[i]); Search must emit it as a
// leaf candidate with the correct global id instead of descending.
TEST(centroids_node_test, zero_size_window_emits_early_leaf) {
  duckdb::MemoryStream file;

  constexpr uint32_t d = 1;
  // Root row 0 is a leaf (window [0,0)); row 1 has two children in the leaf
  // layer. Global ids: root layer base 0 (rows 0,1), leaf layer base 2.
  CentroidsNode root{1, d};
  root.centroids = {0.f, 10.5f};
  root.child_offsets = {0, 0, 2};
  root.size = 2;
  CentroidsNode leaf{0, d};
  leaf.centroids = {10.f, 11.f};
  leaf.size = 2;

  std::vector<CentroidsNode> nodes;
  nodes.emplace_back(std::move(root));
  nodes.emplace_back(std::move(leaf));

  const auto meta = WriteTree(file, VectorMetric::L2Sqr, d, nodes);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  // Query near the early leaf (root row 0) -> its global id 0.
  {
    const std::vector<float> q{0.2f};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u);
    EXPECT_EQ(ids[0], 0u);
  }
  // Query near the leaf-layer cells -> ids 2 / 3, never the early leaf.
  {
    const std::vector<float> q{10.1f};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u);
    EXPECT_EQ(ids[0], 2u);
  }
  {
    const std::vector<float> q{11.1f};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u);
    EXPECT_EQ(ids[0], 3u);
  }
  // Large nprobe surfaces every leaf (early leaf included).
  {
    const std::vector<float> q{5.f};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/100, ids, nullptr);
    EXPECT_EQ(ids.size(), 3u);
  }
}

// A dataset too small to split builds a single real centroids node (the mean),
// not an empty tree: NumClusters()==1, every vector routes to cluster 0 with
// the mean as its centroid, and the on-disk tree searches back to id 0. This
// is the centroid residual quantizers (PQ/RaBitQ) rely on.
TEST(centroids_builder_test, single_cluster_has_mean_centroid) {
  constexpr uint32_t d = 4;
  // 10 vectors << posting_size -> root is a leaf.
  std::vector<float> data;
  for (size_t i = 0; i < 10; ++i) {
    for (uint32_t j = 0; j < d; ++j) {
      data.push_back(static_cast<float>(i * d + j));
    }
  }
  const size_t n = data.size() / d;

  std::vector<float> mean(d, 0.f);
  for (size_t i = 0; i < n; ++i) {
    for (uint32_t j = 0; j < d; ++j) {
      mean[j] += data[i * d + j];
    }
  }
  for (float& m : mean) {
    m /= static_cast<float>(n);
  }

  const auto built =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, {.posting_size = 1024});
  const auto& builder = built.builder;
  EXPECT_EQ(builder.NumClusters(), 1u);
  for (size_t j = 0; j < n; ++j) {
    EXPECT_EQ(built.cluster[j], 0u);
  }
  const auto centroid = builder.ClusterCentroid(0);
  ASSERT_EQ(centroid.size(), d);
  for (uint32_t k = 0; k < d; ++k) {
    EXPECT_NEAR(centroid[k], mean[k], 1e-3f) << "dim " << k;
  }

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};
  const std::span<const float> q{data.data(), d};
  std::vector<uint32_t> ids;
  tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
  ASSERT_EQ(ids.size(), 1u);
  EXPECT_EQ(ids[0], 0u);
}

tests::BuiltCentroids BuildFromColumn(std::span<const float> data, uint32_t d,
                                      const CentroidsBuildParams& params) {
  constexpr field_id kVec = 1;
  const size_t n = data.size() / d;
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  WriteVectorColumn(dir, kVec, d, data);

  auto meta = dir.ReadMeta("seg");
  SegmentReader r{
    format_utils::OpenInput(dir.Fs(), dir.Root(), FileName("seg", kColFile),
                            dir.Written("seg").Size(kColFile), {},
                            duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta)};
  const auto* col = r.Column(kVec);
  SDB_ASSERT(col);
  ColumnCentroidsSource source{*col, r.Ctx(), n, false};
  return tests::BuildCentroids(source, n, d, VectorMetric::L2Sqr, params,
                               &r.Ctx().buffer_manager);
}

TEST(centroids_builder_test, create_small_dataset_builds_one_centroid) {
  constexpr uint32_t d = 4;
  constexpr uint64_t n = 8;
  const auto data = MakeRowMajor(d, n);
  const auto built = BuildFromColumn(data, d, {.posting_size = 1024});
  EXPECT_EQ(built.builder.NumClusters(), 1u);
  EXPECT_EQ(BuiltRootSize(built.builder), 1u);
  ExpectQueriesRouteToTrueNn(built.builder, built.cluster, data, d);
}

TEST(centroids_builder_test, column_build_splits_cells_over_budget) {
  constexpr uint32_t d = 32;
  const auto data = MakeClusters(d, /*n_clusters=*/1024, /*per_cluster=*/4);
  const size_t n = data.size() / d;
  const CentroidsBuildParams params{
    .posting_size = 4,
    .max_fanout = 8,
    .cell_bytes = 512 * d * sizeof(float),
  };
  const auto built = BuildFromColumn(data, d, params);
  EXPECT_LE(built.max_cell, 512u);
  for (size_t row = 0; row < n; ++row) {
    ASSERT_LT(built.cluster[row], built.builder.NumClusters()) << "row " << row;
  }
  {
    SCOPED_TRACE("cell budget");
    ExpectQueriesRouteToTrueNn(built.builder, built.cluster, data, d);
  }

  const auto whole =
    BuildFromColumn(data, d, {.posting_size = 4, .max_fanout = 8});
  EXPECT_GT(whole.max_cell, 512u);
  SCOPED_TRACE("whole cells");
  ExpectQueriesRouteToTrueNn(whole.builder, whole.cluster, data, d);
}

// A cosine build trains and assigns on unit-normalized vectors while Search
// takes the raw vectors (direction-only routing against unit centroids); both
// must pick the same leaf.
TEST(centroids_builder_test, cosine_multilevel_build_search_id_consistency) {
  constexpr uint32_t d = 16;
  const auto data = MakeDirClusters(d, /*n_clusters=*/16, /*per_cluster=*/3);
  const size_t n = data.size() / d;

  const auto built =
    tests::BuildCentroids(data, d, VectorMetric::Cosine, DeepParams());
  const auto& builder = built.builder;
  const auto& build_id = built.cluster;
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(build_id[j], builder.NumClusters());
  }

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  for (size_t i = 0; i < n; ++i) {
    const std::span<const float> q{data.data() + i * d, d};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u) << "row " << i;
    EXPECT_EQ(ids[0], build_id[i]) << "row " << i;
  }
}

TEST(clustering_test, cosine_centroids_are_unit_norm) {
  constexpr uint32_t d = 64;
  std::mt19937 rng{7};
  std::normal_distribution<float> g{0.f, 1.f};

  const auto train = [&](size_t n, uint32_t k) {
    std::vector<float> data(n * d);
    for (auto& x : data) {
      x = g(rng);
    }
    NormalizeRows(data.data(), n, d);
    auto centroids = TrainCentroids(VectorMetric::Cosine, data.data(), n, k, d,
                                    /*seed=*/1, /*niter=*/2);
    ASSERT_EQ(centroids.size(), static_cast<size_t>(k) * d);
    for (uint32_t c = 0; c < k; ++c) {
      float sum = 0.f;
      for (uint32_t j = 0; j < d; ++j) {
        const float v = centroids[c * d + j];
        sum += v * v;
      }
      const float norm = std::sqrt(sum);
      EXPECT_TRUE(norm < 1e-3f || std::abs(norm - 1.f) < 1e-3f)
        << "k=" << k << " centroid " << c << " norm " << norm;
    }
  };

  train(/*n=*/2000, /*k=*/64);
  train(/*n=*/16384, /*k=*/4096);
}

// Regression: a genuine >=3-layer tree must route every vector to the same leaf
// id on the deserialized tree as the build put it in. A small
// max_fanout square-roots the leaf count down over several layers, exercising
// the descent leaf-id numbering across >=3 layers (the 2-layer case is covered
// by multilevel_build_search_id_consistency).
TEST(centroids_builder_test, three_level_build_search_id_consistency) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/256, /*per_cluster=*/1);
  const size_t n = data.size() / d;

  const CentroidsBuildParams params{.posting_size = 1, .max_fanout = 4};
  const auto built =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, params);
  const auto& builder = built.builder;
  const auto& build_id = built.cluster;
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(build_id[j], builder.NumClusters());
  }

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};
  EXPECT_GE(tree.Levels(), 3u);
  EXPECT_LE(tree.Root().size, 4u);

  for (size_t i = 0; i < n; ++i) {
    const std::span<const float> q{data.data() + i * d, d};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u) << "row " << i;
    EXPECT_EQ(ids[0], build_id[i]) << "row " << i;
  }
}

TEST(centroids_builder_test, open_reads_exactly_the_root_level) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/256, /*per_cluster=*/1);
  size_t levels = 0;
  size_t root_size = 0;
  const auto check = [&](const std::vector<float>& sample,
                         const CentroidsBuildParams& params) {
    const auto builder =
      tests::BuildCentroids(sample, d, VectorMetric::L2Sqr, params).builder;
    duckdb::MemoryStream file;
    file.Write<uint64_t>(0);
    const auto meta = builder.Serialize(file);
    const uint64_t tree_end = file.GetPosition();
    file.Write<uint64_t>(0);
    const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
    const CentroidsTree tree{meta, 0, *input};
    levels = tree.Levels();
    root_size = tree.Root().size;

    EXPECT_EQ(levels == 1, meta.offset + meta.size == tree_end);
  };

  check(data, {.posting_size = 1, .max_fanout = 4});
  EXPECT_GE(levels, 3u);
  check(data, {.posting_size = 16, .max_fanout = 16});
  EXPECT_EQ(levels, 2u);
  check(data, {.posting_size = 256});
  EXPECT_EQ(levels, 1u);
  EXPECT_NE(root_size, 0u);
  check({}, {.posting_size = 1024});
  EXPECT_EQ(root_size, 0u);
}

TEST(centroids_builder_test, multilevel_search_recall_matches_bruteforce) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/256, /*per_cluster=*/1);
  const size_t n = data.size() / d;

  const CentroidsBuildParams params{.posting_size = 1, .max_fanout = 4};
  const auto builder =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, params).builder;

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  // Enumerate every leaf id + centroid via an all-covering probe.
  std::vector<uint32_t> leaf_ids;
  std::vector<float> leaf_cens;
  tree.Search(std::span<const float>{data.data(), d}, in,
              static_cast<uint32_t>(n), leaf_ids, &leaf_cens);
  const size_t n_leaves = leaf_ids.size();
  ASSERT_GT(n_leaves, 1u);
  ASSERT_EQ(leaf_cens.size(), n_leaves * d);

  const auto l2 = [&](const float* a, const float* b) {
    float s = 0.f;
    for (uint32_t j = 0; j < d; ++j) {
      const float e = a[j] - b[j];
      s += e * e;
    }
    return s;
  };

  const uint32_t nprobe = 128;
  const uint32_t k =
    std::min<uint32_t>(nprobe, static_cast<uint32_t>(n_leaves));
  size_t hit = 0;
  size_t total = 0;
  for (size_t i = 0; i < n; ++i) {
    const float* q = data.data() + i * d;
    std::vector<std::pair<float, uint32_t>> scored;
    scored.reserve(n_leaves);
    for (size_t l = 0; l < n_leaves; ++l) {
      scored.emplace_back(l2(q, leaf_cens.data() + l * d), leaf_ids[l]);
    }
    std::partial_sort(scored.begin(), scored.begin() + k, scored.end());

    std::vector<uint32_t> got;
    tree.Search(std::span<const float>{q, d}, in, nprobe, got, nullptr);
    for (uint32_t t = 0; t < k; ++t) {
      if (std::find(got.begin(), got.end(), scored[t].second) != got.end()) {
        ++hit;
      }
    }
    total += k;
  }
  const double recall = static_cast<double>(hit) / static_cast<double>(total);
  EXPECT_GE(recall, 0.999) << "multi-level Search recall vs brute force";
}

// Rows drawn with variance decaying along a random orthonormal basis, so the
// energy is concentrated in a subspace that is not axis-aligned -- exactly the
// case a PCA rotation has to discover.
std::vector<float> MakeAnisotropic(uint32_t d, size_t n, uint32_t seed) {
  auto basis = MakeRotation(d, seed);
  std::mt19937 rng{seed};
  std::normal_distribution<float> nd{0.f, 1.f};
  std::vector<float> coef(d);
  std::vector<float> out(n * d, 0.f);
  for (size_t i = 0; i < n; ++i) {
    for (uint32_t j = 0; j < d; ++j) {
      coef[j] = nd(rng) / static_cast<float>(j + 1);
    }
    float* row = out.data() + i * d;
    for (uint32_t j = 0; j < d; ++j) {
      const float* b = basis.data() + size_t{j} * d;
      for (uint32_t t = 0; t < d; ++t) {
        row[t] += coef[j] * b[t];
      }
    }
  }
  return out;
}

double TailEnergy(const float* data, size_t n, uint32_t d, uint32_t from) {
  double tail = 0.0;
  double total = 0.0;
  for (size_t i = 0; i < n; ++i) {
    const float* row = data + i * d;
    for (uint32_t j = 0; j < d; ++j) {
      const double sq = static_cast<double>(row[j]) * row[j];
      total += sq;
      if (j >= from) {
        tail += sq;
      }
    }
  }
  return total == 0.0 ? 0.0 : tail / total;
}

TEST(pca_rotation_test, orthonormal_preserves_distances_and_concentrates) {
  const uint32_t d = 64;
  const size_t n = 4096;
  auto data = MakeAnisotropic(d, n, 11);

  auto rotation = TrainPcaRotation(data.data(), n, d);
  ASSERT_EQ(rotation.size(), size_t{d} * d);

  for (uint32_t i = 0; i < d; ++i) {
    for (uint32_t j = i; j < d; ++j) {
      double dot = 0.0;
      for (uint32_t t = 0; t < d; ++t) {
        dot += static_cast<double>(rotation[size_t{i} * d + t]) *
               rotation[size_t{j} * d + t];
      }
      ASSERT_NEAR(dot, i == j ? 1.0 : 0.0, 2e-3) << "i=" << i << " j=" << j;
    }
  }

  std::vector<float> rotated(data.size());
  ApplyRotation(rotation.data(), d, n, data.data(), rotated.data());

  for (size_t i = 0; i + 1 < 32; ++i) {
    const float* a = data.data() + i * d;
    const float* b = data.data() + (i + 1) * d;
    const float* ra = rotated.data() + i * d;
    const float* rb = rotated.data() + (i + 1) * d;
    double l2 = 0.0, rl2 = 0.0, ip = 0.0, rip = 0.0;
    for (uint32_t t = 0; t < d; ++t) {
      l2 += (a[t] - b[t]) * static_cast<double>(a[t] - b[t]);
      rl2 += (ra[t] - rb[t]) * static_cast<double>(ra[t] - rb[t]);
      ip += static_cast<double>(a[t]) * b[t];
      rip += static_cast<double>(ra[t]) * rb[t];
    }
    ASSERT_NEAR(rl2, l2, 1e-3 * (1.0 + l2)) << "row " << i;
    ASSERT_NEAR(rip, ip, 1e-3 * (1.0 + std::fabs(ip))) << "row " << i;
  }

  std::vector<float> one(d);
  ApplyRotation(rotation.data(), d, 1, data.data(), one.data());
  for (uint32_t t = 0; t < d; ++t) {
    ASSERT_NEAR(one[t], rotated[t], 1e-4) << "dim " << t;
  }

  const uint32_t from = d / 4;
  const double raw_tail = TailEnergy(data.data(), n, d, from);
  const double rot_tail = TailEnergy(rotated.data(), n, d, from);
  EXPECT_LT(rot_tail, raw_tail / 4)
    << "rotated tail " << rot_tail << " vs raw " << raw_tail;
}

TEST(pca_rotation_test, eigenvalues_are_descending) {
  const uint32_t d = 32;
  const size_t n = 2048;
  auto data = MakeAnisotropic(d, n, 5);
  auto rotation = TrainPcaRotation(data.data(), n, d);
  ASSERT_EQ(rotation.size(), size_t{d} * d);

  std::vector<float> rotated(data.size());
  ApplyRotation(rotation.data(), d, n, data.data(), rotated.data());

  std::vector<double> energy(d, 0.0);
  for (size_t i = 0; i < n; ++i) {
    const float* row = rotated.data() + i * d;
    for (uint32_t j = 0; j < d; ++j) {
      energy[j] += static_cast<double>(row[j]) * row[j];
    }
  }
  for (uint32_t j = 0; j + 1 < d; ++j) {
    EXPECT_GE(energy[j] * 1.001 + 1e-6, energy[j + 1])
      << "dim " << j << ": " << energy[j] << " then " << energy[j + 1];
  }
}

namespace {

// A 3-layer tree whose nearest root centroid does NOT lead to the nearest leaf:
// leaf 5.0 sits under the far root row (centroid 10), so a descent that keeps
// only the best child per node cannot reach it. Layers coarsest-first, global
// ids: root 0-1, L1 2-5, leaves 6-13.
std::vector<CentroidsNode> MakeGreedyTrapTree(uint32_t d) {
  CentroidsNode root{2, d};
  root.centroids = {0.f, 10.f};
  root.child_offsets = {0, 2, 4};
  root.size = 2;
  CentroidsNode mid{1, d};
  mid.centroids = {0.f, 1.f, 10.f, 11.f};
  mid.child_offsets = {0, 2, 4, 6, 8};
  mid.size = 4;
  CentroidsNode leaf{0, d};
  leaf.centroids = {0.f, 0.5f, 1.f, 1.5f, 5.f, 10.f, 11.f, 12.f};
  leaf.size = 8;

  std::vector<CentroidsNode> nodes;
  nodes.emplace_back(std::move(root));
  nodes.emplace_back(std::move(mid));
  nodes.emplace_back(std::move(leaf));
  return nodes;
}

}  // namespace

TEST(centroids_node_test, beam_escapes_greedy_trap) {
  duckdb::MemoryStream file;

  constexpr uint32_t d = 1;
  const auto nodes = MakeGreedyTrapTree(d);

  const auto meta = WriteTree(file, VectorMetric::L2Sqr, d, nodes);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};
  ASSERT_EQ(tree.Levels(), 3u);

  const std::vector<float> q{4.9f};
  {
    std::vector<uint32_t> ids;
    tree.Search(q, in, 1, ids, nullptr);
    EXPECT_EQ(ids, (std::vector<uint32_t>{9}));
  }
  {
    std::vector<uint32_t> ids;
    tree.Search(q, in, 4, ids, nullptr);
    EXPECT_EQ(ids, (std::vector<uint32_t>{10, 9, 8, 7}));
  }
  {
    std::vector<uint32_t> ids;
    tree.Search(q, in, 1, ids, nullptr, 2);
    EXPECT_EQ(ids, (std::vector<uint32_t>{9}));
  }
  {
    std::vector<uint32_t> ids;
    tree.Search(q, in, 1, ids, nullptr, 3);
    EXPECT_EQ(ids, (std::vector<uint32_t>{10}));
  }
}

TEST(centroids_node_test, full_nprobe_reaches_every_leaf_under_wide_root) {
  duckdb::MemoryStream file;

  constexpr uint32_t d = 1;
  constexpr size_t kRows = 32;
  CentroidsNode root{2, d};
  CentroidsNode mid{1, d};
  CentroidsNode leaf{0, d};
  root.child_offsets.push_back(0);
  mid.child_offsets.push_back(0);
  for (size_t i = 0; i < kRows; ++i) {
    const auto x = static_cast<float>(i) * 10.f;
    root.centroids.push_back(x);
    root.child_offsets.push_back(i + 1);
    mid.centroids.push_back(x);
    mid.child_offsets.push_back(2 * (i + 1));
    leaf.centroids.push_back(x - 1.f);
    leaf.centroids.push_back(x + 1.f);
  }
  root.size = kRows;
  mid.size = kRows;
  leaf.size = 2 * kRows;

  std::vector<CentroidsNode> nodes;
  nodes.emplace_back(std::move(root));
  nodes.emplace_back(std::move(mid));
  nodes.emplace_back(std::move(leaf));

  const auto meta = WriteTree(file, VectorMetric::L2Sqr, d, nodes);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};
  ASSERT_EQ(tree.Levels(), 3u);

  std::vector<uint32_t> all(2 * kRows);
  std::iota(all.begin(), all.end(), static_cast<uint32_t>(2 * kRows));
  for (const float x : {0.f, 155.f, 310.f}) {
    const std::vector<float> q{x};
    std::vector<uint32_t> ids;
    tree.Search(q, in, static_cast<uint32_t>(2 * kRows), ids, nullptr);
    std::ranges::sort(ids);
    EXPECT_EQ(ids, all) << "query " << x;
  }

  const std::vector<float> q{155.f};
  std::vector<uint32_t> ids;
  tree.Search(q, in, static_cast<uint32_t>(2 * kRows), ids, nullptr, 4);
  std::ranges::sort(ids);
  EXPECT_EQ(ids, (std::vector<uint32_t>{92, 93, 94, 95, 96, 97, 98, 99}));
}

TEST(centroids_builder_test, beam_recall_on_boundary_queries) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, 256, 1);

  const CentroidsBuildParams params{.posting_size = 1, .max_fanout = 4};
  const auto builder =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, params).builder;

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};
  ASSERT_GE(tree.Levels(), 3u);

  const auto n = static_cast<uint32_t>(data.size() / d);
  std::vector<uint32_t> leaf_ids;
  std::vector<float> leaf_cens;
  tree.Search(std::span<const float>{data.data(), d}, in, n, leaf_ids,
              &leaf_cens);
  const size_t n_leaves = leaf_ids.size();
  ASSERT_GT(n_leaves, 1u);
  ASSERT_EQ(leaf_cens.size(), n_leaves * d);

  const auto l2 = [&](const float* a, const float* b) {
    float s = 0.f;
    for (uint32_t j = 0; j < d; ++j) {
      const float e = a[j] - b[j];
      s += e * e;
    }
    return s;
  };

  std::mt19937 rng{7};
  std::uniform_real_distribution<float> pos{0.f, 15000.f};
  std::vector<float> queries(200 * d);
  for (auto& v : queries) {
    v = pos(rng);
  }
  const size_t nq = queries.size() / d;

  const auto recall_at = [&](uint32_t nprobe, uint32_t beam) {
    const auto k = std::min<size_t>(nprobe, n_leaves);
    size_t hit = 0;
    for (size_t i = 0; i < nq; ++i) {
      const float* q = queries.data() + i * d;
      std::vector<std::pair<float, uint32_t>> scored;
      scored.reserve(n_leaves);
      for (size_t l = 0; l < n_leaves; ++l) {
        scored.emplace_back(l2(q, leaf_cens.data() + l * d), leaf_ids[l]);
      }
      std::partial_sort(scored.begin(), scored.begin() + k, scored.end());
      std::vector<uint32_t> got;
      tree.Search(std::span<const float>{q, d}, in, nprobe, got, nullptr, beam);
      for (size_t t = 0; t < k; ++t) {
        if (std::ranges::find(got, scored[t].second) != got.end()) {
          ++hit;
        }
      }
    }
    return static_cast<double>(hit) / static_cast<double>(nq * k);
  };

  EXPECT_LT(recall_at(1, 0), 0.6);
  EXPECT_DOUBLE_EQ(recall_at(1, 16), 1.0);
  EXPECT_GE(recall_at(16, 0), 0.99);
  EXPECT_DOUBLE_EQ(recall_at(64, 0), 1.0);
  EXPECT_DOUBLE_EQ(recall_at(static_cast<uint32_t>(n_leaves), 0), 1.0);
}

TEST(matrix_qr_test, blocked_qr_orthonormal_and_spanning) {
  std::mt19937 rng{7};
  std::normal_distribution<float> nd{0.f, 1.f};
  const std::vector<std::pair<int, int>> shapes = {
    {4, 4}, {9, 5}, {33, 17}, {64, 64}, {96, 64}, {256, 200}};
  for (const auto [m, n] : shapes) {
    std::vector<float> a(static_cast<size_t>(m) * n);
    for (auto& x : a) {
      x = nd(rng);
    }
    std::vector<float> q = a;
    irs::MatrixQr(m, n, q.data());

    for (int i = 0; i < n; ++i) {
      for (int j = i; j < n; ++j) {
        double dot = 0.0;
        for (int r = 0; r < m; ++r) {
          dot += static_cast<double>(q[r + static_cast<size_t>(i) * m]) *
                 q[r + static_cast<size_t>(j) * m];
        }
        ASSERT_NEAR(dot, i == j ? 1.0 : 0.0, 2e-3)
          << "m=" << m << " n=" << n << " i=" << i << " j=" << j;
      }
    }

    for (int col = 0; col < n; col += std::max(1, n / 8)) {
      std::vector<double> coef(n, 0.0);
      for (int i = 0; i < n; ++i) {
        double c = 0.0;
        for (int r = 0; r < m; ++r) {
          c += static_cast<double>(q[r + static_cast<size_t>(i) * m]) *
               a[r + static_cast<size_t>(col) * m];
        }
        coef[i] = c;
      }
      for (int r = 0; r < m; ++r) {
        double p = 0.0;
        for (int i = 0; i < n; ++i) {
          p += coef[i] * q[r + static_cast<size_t>(i) * m];
        }
        const double want = a[r + static_cast<size_t>(col) * m];
        ASSERT_NEAR(p, want, 2e-3 * (1.0 + std::fabs(want)))
          << "m=" << m << " n=" << n << " col=" << col << " r=" << r;
      }
    }
  }
}

TEST(rotation_test, applied_rotation_matches_rows_and_transpose_inverts_it) {
  for (const uint32_t d : {1U, 8U, 31U, 64U, 100U}) {
    const auto r = irs::MakeRotation(d, 7 + d);
    ASSERT_EQ(r.size(), size_t{d} * d);
    std::mt19937 rng{d};
    std::normal_distribution<float> nd{0.f, 1.f};
    for (const size_t n : {size_t{1}, size_t{2}, size_t{37}}) {
      std::vector<float> x(n * d);
      for (auto& v : x) {
        v = nd(rng);
      }
      std::vector<float> y(n * d);
      irs::ApplyRotation(r.data(), d, n, x.data(), y.data());
      std::vector<float> row(d);
      for (size_t i = 0; i < n; ++i) {
        irs::RotateVector(r.data(), x.data() + i * d, row.data(), d);
        for (uint32_t j = 0; j < d; ++j) {
          ASSERT_NEAR(y[i * d + j], row[j], 1e-4f) << d << " " << n;
        }
      }
      std::vector<float> back(n * d);
      irs::ApplyRotationTransposed(r.data(), d, n, y.data(), back.data());
      for (size_t i = 0; i < n * d; ++i) {
        ASSERT_NEAR(back[i], x[i], 1e-4f) << d << " " << n;
      }
    }
  }
}

double KMeansObjective(const float* data, size_t n, const float* c, uint32_t k,
                       uint32_t d) {
  double total = 0.0;
  for (size_t i = 0; i < n; ++i) {
    const float* x = data + i * d;
    double best = 0.0;
    for (uint32_t j = 0; j < k; ++j) {
      const float* cj = c + static_cast<size_t>(j) * d;
      double s = 0.0;
      for (uint32_t t = 0; t < d; ++t) {
        const double diff = static_cast<double>(x[t]) - cj[t];
        s += diff * diff;
      }
      if (j == 0 || s < best) {
        best = s;
      }
    }
    total += best;
  }
  return total;
}

TEST(clustering_test, superkmeans_matches_kmeans_quality_and_is_deterministic) {
  const uint32_t d = 64;
  const size_t nclusters = 64, per = 20;
  auto data = MakeClusters(d, nclusters, per);
  const size_t n = nclusters * per;
  const uint32_t k = 64;

  auto skm = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d,
                            /*seed=*/1234, /*niter=*/8, /*nredo=*/1,
                            ClusteringAlgo::FlatSuperKMeans);
  auto lloyd = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d,
                              /*seed=*/1234, /*niter=*/8, /*nredo=*/1,
                              ClusteringAlgo::Lloyd);

  ASSERT_EQ(skm.size(), static_cast<size_t>(k) * d);
  for (float x : skm) {
    ASSERT_TRUE(std::isfinite(x));
  }

  const double obj_skm = KMeansObjective(data.data(), n, skm.data(), k, d);
  const double obj_lloyd = KMeansObjective(data.data(), n, lloyd.data(), k, d);
  EXPECT_LE(obj_skm, 1.5 * obj_lloyd)
    << "skm=" << obj_skm << " lloyd=" << obj_lloyd;

  auto skm2 = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d, 1234, 8,
                             1, ClusteringAlgo::FlatSuperKMeans);
  ASSERT_EQ(skm.size(), skm2.size());
  EXPECT_EQ(0,
            std::memcmp(skm.data(), skm2.data(), skm.size() * sizeof(float)));
}

TEST(clustering_test, superkmeans_injected_rotation_matches_self_init) {
  const uint32_t d = 64;
  const size_t nclusters = 64, per = 20;
  auto data = MakeClusters(d, nclusters, per);
  const size_t n = nclusters * per;
  const uint32_t k = 64;
  const uint32_t seed = 1234;

  auto rotation = MakeRotation(d, seed);
  ASSERT_EQ(rotation.size(), static_cast<size_t>(d) * d);

  auto injected = TrainCentroids(
    VectorMetric::L2Sqr, data.data(), n, k, d, seed,
    /*niter=*/8, /*nredo=*/1, ClusteringAlgo::FlatSuperKMeans, rotation.data());
  auto self_init =
    TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d, seed,
                   /*niter=*/8, /*nredo=*/1, ClusteringAlgo::FlatSuperKMeans,
                   /*rotation=*/nullptr);

  ASSERT_EQ(injected.size(), static_cast<size_t>(k) * d);
  ASSERT_EQ(injected.size(), self_init.size());
  EXPECT_EQ(0, std::memcmp(injected.data(), self_init.data(),
                           injected.size() * sizeof(float)));
}

// A d>=32 build with a max_fanout below the leaf count yields a genuine
// multi-level tree whose deserialized Search routes every training vector to
// the leaf id the build put it in. Well-separated blobs make greedy descent and
// beam search agree.
TEST(centroids_builder_test, wide_multilevel_build_search_id_consistency) {
  constexpr uint32_t d = 32;
  const auto data = MakeClusters(d, /*n_clusters=*/1024, /*per_cluster=*/4);
  const size_t n = data.size() / d;
  const size_t target_leaves = 1024;  // ceil(n / posting_size)

  const CentroidsBuildParams params{.posting_size = 4, .max_fanout = 32};
  const auto built =
    tests::BuildCentroids(data, d, VectorMetric::L2Sqr, params);
  const auto& builder = built.builder;
  const auto& build_id = built.cluster;
  const size_t n_clusters = builder.NumClusters();
  // A flat build would have exactly `target_leaves` centroids; the extra rows
  // are the interior layers, so this confirms the tree really went multi-level.
  EXPECT_GT(n_clusters, target_leaves);
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(build_id[j], n_clusters);
  }

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  size_t matches = 0;
  for (size_t i = 0; i < n; ++i) {
    const std::span<const float> q{data.data() + i * d, d};
    std::vector<uint32_t> ids;
    tree.Search(q, in, /*nprobe=*/1, ids, nullptr);
    ASSERT_EQ(ids.size(), 1u) << "row " << i;
    ASSERT_LT(ids[0], n_clusters) << "row " << i;
    matches += (ids[0] == build_id[i]);
  }
  // Greedy build-descent and beam Search agree for all but a few near-boundary
  // points (interior cells don't align exactly with leaf cells). A leaf-
  // numbering or child-offset bug would instead break nearly every row.
  EXPECT_GE(matches, static_cast<size_t>(0.99 * static_cast<double>(n)));
}

TEST(centroids_builder_test, leaf_centroids_are_means_of_their_rows) {
  constexpr uint32_t d = 32;
  const auto data = MakeClusters(d, /*n_clusters=*/1024, /*per_cluster=*/4);
  const size_t n = data.size() / d;
  for (const size_t cell_bytes : {size_t{0}, size_t{64} * d * sizeof(float)}) {
    const auto built = tests::BuildCentroids(
      data, d, VectorMetric::L2Sqr,
      {.posting_size = 4, .max_fanout = 32, .cell_bytes = cell_bytes});
    const size_t clusters = built.builder.NumClusters();
    std::vector<double> sums(clusters * d, 0.0);
    std::vector<size_t> counts(clusters, 0);
    for (size_t row = 0; row < n; ++row) {
      const size_t id = built.cluster[row];
      ASSERT_LT(id, clusters) << "row " << row << " budget " << cell_bytes;
      ++counts[id];
      for (uint32_t t = 0; t < d; ++t) {
        sums[id * d + t] += data[row * d + t];
      }
    }
    for (size_t id = 0; id < clusters; ++id) {
      if (counts[id] == 0) {
        continue;
      }
      const auto centroid = built.builder.ClusterCentroid(id);
      for (uint32_t t = 0; t < d; ++t) {
        EXPECT_NEAR(centroid[t],
                    sums[id * d + t] / static_cast<double>(counts[id]), 1e-2)
          << "cluster " << id << " dim " << t << " budget " << cell_bytes;
      }
    }
  }
}

TEST(clustering_test, streaming_one_window_matches_fixed_training) {
  constexpr uint32_t d = 32;
  constexpr uint32_t k = 13;
  const auto data = MakeDirClusters(d, 16, 29);
  const size_t n = data.size() / d;
  for (const auto metric : {VectorMetric::L2Sqr, VectorMetric::InnerProduct,
                            VectorMetric::Cosine}) {
    auto rows = data;
    if (metric == VectorMetric::Cosine) {
      NormalizeRows(rows.data(), n, d);
    }
    const auto fixed = TrainCentroids(metric, rows.data(), n, k, d, 7, 3, 1,
                                      ClusteringAlgo::EMeans);
    std::vector<float> window(rows.size());
    size_t passes = 0;
    const auto streamed = TrainStreamingEMeans(
      metric, n, n, k, d, 7, 0, window,
      [&](std::span<const TrainingRange> ranges, EMeansSink sink) {
        ++passes;
        ASSERT_EQ(ranges.size(), 1u);
        EXPECT_EQ(ranges.front().first, 0u);
        EXPECT_EQ(ranges.front().count, n);
        for (size_t i = 0; i < n; i += 17) {
          sink(std::span{rows}.subspan(i * d, std::min<size_t>(17, n - i) * d));
        }
      });
    EXPECT_EQ(passes, 3u);
    EXPECT_EQ(streamed, fixed);
  }
}

TEST(clustering_test, fresh_samples_are_disjoint_until_exhausted) {
  constexpr size_t per_epoch = 137;
  constexpr size_t n = 3 * per_epoch;
  const auto data = MakeRowMajor(1, n);
  const auto run = [&](uint32_t seed) {
    std::vector<float> window(11);
    std::vector<size_t> seen(n);
    std::vector<std::vector<size_t>> samples;
    const auto centroids = TrainStreamingEMeans(
      VectorMetric::L2Sqr, n, per_epoch, 1, 1, seed, 4, window,
      [&](std::span<const TrainingRange> ranges, EMeansSink sink) {
        auto& sample = samples.emplace_back();
        size_t cursor = 0;
        for (const auto [first, count] : ranges) {
          EXPECT_GE(first, cursor);
          ASSERT_LE(first + count, n);
          cursor = first + count;
          for (size_t i = first; i < cursor; ++i) {
            EXPECT_EQ(seen[i]++, (samples.size() - 1) / 3);
            sample.push_back(i);
          }
          sink(std::span{data}.subspan(first, count));
        }
        EXPECT_EQ(sample.size(), per_epoch);
      });
    EXPECT_EQ(samples.size(), 4u);
    EXPECT_EQ(centroids.size(), 1u);
    if (!centroids.empty() && !samples.empty()) {
      double mean = 0;
      for (const auto row : samples.back()) {
        mean += data[row];
      }
      EXPECT_NEAR(centroids.front(), mean / per_epoch, 1e-4);
    }
    return samples;
  };
  const auto samples = run(19);
  EXPECT_EQ(samples, run(19));
  EXPECT_NE(samples, run(21));
}

TEST(clustering_test, streaming_keeps_centroids_across_passes) {
  std::vector<float> window(2);
  const std::vector<float> first{0, 100};
  const std::vector<float> last{0, 0};
  size_t passes = 0;
  auto centroids =
    TrainStreamingEMeans(VectorMetric::L2Sqr, 4, 2, 2, 1, 7, 2, window,
                         [&](std::span<const TrainingRange>, EMeansSink sink) {
                           sink(passes++ == 0 ? first : last);
                         });
  absl::c_sort(centroids);
  EXPECT_EQ(centroids, first);
}

TEST(clustering_test, streaming_full_filters_invalid_rows_and_drains_tail) {
  constexpr size_t n = 1031;
  constexpr uint32_t d = 32;
  auto data = MakeRowMajor(d, n);
  data[0] = std::numeric_limits<float>::infinity();
  data[2 * d + 1] = std::numeric_limits<float>::quiet_NaN();
  data[4 * d] = std::numeric_limits<float>::max();
  std::vector<float> window(7 * d);
  const auto train = [&](size_t rows) {
    return TrainStreamingEMeans(
      VectorMetric::L2Sqr, rows, rows, 1, d, 42, 3, window,
      [&](std::span<const TrainingRange> ranges, EMeansSink sink) {
        ASSERT_EQ(ranges.size(), 1u);
        EXPECT_EQ(ranges.front().first, 0u);
        EXPECT_EQ(ranges.front().count, rows);
        sink(std::span{data}.first(rows * d));
      });
  };
  const auto centers = train(n);
  ASSERT_EQ(centers.size(), d);
  for (size_t j = 0; j < d; ++j) {
    double sum = 0;
    for (size_t i = 0; i < n; ++i) {
      if (i != 0 && i != 2 && i != 4) {
        sum += data[i * d + j];
      }
    }
    EXPECT_NEAR(centers[j], sum / (n - 3), 0.02);
  }
  EXPECT_EQ(train(1), std::vector<float>(d, 0.f));
  EXPECT_TRUE(train(0).empty());
}

TEST(centroids_builder_test,
     training_passes_precede_one_complete_routing_scan) {
  constexpr size_t n = 1024;
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, 256, 4);
  struct Source final : CentroidsSource {
    explicit Source(std::span<const float> data) : memory{data, 8, false} {}
    void Scan(std::span<const TrainingRange> ranges, ScanSink sink) final {
      size_t rows = 0;
      for (const auto range : ranges) {
        rows += range.count;
      }
      scans.push_back(rows);
      memory.Scan(ranges, sink);
    }
    void Gather(std::span<const doc_id_t> docs, std::span<float> rows) final {
      memory.Gather(docs, rows);
    }
    size_t Sample(std::span<float> rows) final {
      ++samples;
      return memory.Sample(rows);
    }
    tests::MemoryCentroidsSource memory;
    std::vector<size_t> scans;
    size_t samples = 0;
  };
  const auto check = [&](EMeansTraining mode, size_t samples,
                         const std::vector<size_t>& scans) {
    Source source{data};
    const CentroidsBuildParams params{
      .posting_size = 8,
      .max_fanout = 4,
      .sample_factor = 0.125,
      .cell_bytes = 37 * d * sizeof(float),
      .training = mode,
      .niter = 2,
    };
    const auto built =
      tests::BuildCentroids(source, n, d, VectorMetric::L2Sqr, params, nullptr);
    EXPECT_EQ(source.samples, samples);
    EXPECT_EQ(source.scans, scans);
    EXPECT_LE(built.max_cell, 37u);
    for (const size_t id : built.cluster) {
      ASSERT_LT(id, built.builder.NumClusters());
    }
  };
  check(EMeansTraining::Fixed, 1, {n});
  check(EMeansTraining::Fresh, 0, {128, 128, n});
  check(EMeansTraining::Full, 0, {n, n, n});
}

TEST(clustering_test, streaming_rejects_incompatible_training_parameters) {
  const auto rows = MakeRowMajor(4, 16);
  const auto unused = [](std::span<const TrainingRange>, EMeansSink) {
    FAIL() << "invalid input must not be read";
  };
  std::vector<float> small(4);
  ASSERT_SQL_ERROR(TrainStreamingEMeans(VectorMetric::L2Sqr, 16, 16, 2, 4, 42,
                                        3, small, unused),
                   ERRCODE_INVALID_PARAMETER_VALUE);
  for (const auto algo :
       {ClusteringAlgo::Lloyd, ClusteringAlgo::FlatSuperKMeans,
        ClusteringAlgo::SuperEMeans}) {
    const CentroidsBuildParams params{
      .posting_size = 4, .algo = algo, .training = EMeansTraining::Fresh};
    ASSERT_SQL_ERROR(
      tests::BuildCentroids(rows, 4, VectorMetric::L2Sqr, params),
      ERRCODE_INVALID_PARAMETER_VALUE);
  }
}

TEST(centroids_builder_test, streaming_column_and_memory_route_the_same_rows) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, 256, 9);
  for (const auto mode : {EMeansTraining::Fresh, EMeansTraining::Full}) {
    const CentroidsBuildParams params{
      .posting_size = 16,
      .max_fanout = 8,
      .sample_factor = 0.125,
      .cell_bytes = 137 * d * sizeof(float),
      .training = mode,
    };
    const auto column = BuildFromColumn(data, d, params);
    const auto memory =
      tests::BuildCentroids(data, d, VectorMetric::L2Sqr, params);
    EXPECT_LE(column.max_cell, 137u);
    EXPECT_EQ(column.cluster, memory.cluster);
    for (const auto id : column.cluster) {
      ASSERT_LT(id, column.builder.NumClusters());
    }
    ExpectQueriesRouteToTrueNn(column.builder, column.cluster, data, d);
  }
}

TEST(clustering_test, superkmeans_angular_centroids_unit_norm) {
  const uint32_t d = 64;
  auto data = MakeClusters(d, 40, 20);
  const size_t n = 40 * 20;
  NormalizeRows(data.data(), n, d);
  const uint32_t k = 32;
  auto c = TrainCentroids(VectorMetric::Cosine, data.data(), n, k, d,
                          /*seed=*/7, /*niter=*/8, /*nredo=*/1,
                          ClusteringAlgo::FlatSuperKMeans);
  ASSERT_EQ(c.size(), static_cast<size_t>(k) * d);
  for (uint32_t j = 0; j < k; ++j) {
    double s = 0.0;
    for (uint32_t t = 0; t < d; ++t) {
      const double v = c[static_cast<size_t>(j) * d + t];
      s += v * v;
    }
    EXPECT_NEAR(std::sqrt(s), 1.0, 1e-3) << "centroid " << j;
  }
}

TEST(clustering_test, emeans_matches_lloyd_quality_and_is_deterministic) {
  const uint32_t d = 64;
  const size_t nclusters = 64, per = 20;
  auto data = MakeClusters(d, nclusters, per);
  const size_t n = nclusters * per;
  const uint32_t k = 64;

  auto emeans = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d,
                               /*seed=*/1234, /*niter=*/3, /*nredo=*/1,
                               ClusteringAlgo::EMeans);
  auto lloyd = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d,
                              /*seed=*/1234, /*niter=*/25, /*nredo=*/1,
                              ClusteringAlgo::Lloyd);
  ASSERT_EQ(emeans.size(), static_cast<size_t>(k) * d);
  for (float x : emeans) {
    ASSERT_TRUE(std::isfinite(x));
  }
  const double obj_emeans =
    KMeansObjective(data.data(), n, emeans.data(), k, d);
  const double obj_lloyd = KMeansObjective(data.data(), n, lloyd.data(), k, d);
  EXPECT_LE(obj_emeans, 1.1 * obj_lloyd)
    << "emeans=" << obj_emeans << " lloyd=" << obj_lloyd;

  auto again = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d, 1234,
                              3, 1, ClusteringAlgo::EMeans);
  ASSERT_EQ(emeans.size(), again.size());
  EXPECT_EQ(
    0, std::memcmp(emeans.data(), again.data(), emeans.size() * sizeof(float)));
}

TEST(clustering_test, emeans_single_centroid_is_the_mean) {
  const uint32_t d = 16;
  auto data = MakeClusters(d, 8, 50);
  const size_t n = data.size() / d;
  auto c = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, /*k=*/1, d,
                          /*seed=*/5, /*niter=*/2, /*nredo=*/1,
                          ClusteringAlgo::EMeans);
  ASSERT_EQ(c.size(), d);
  for (uint32_t t = 0; t < d; ++t) {
    double mean = 0;
    for (size_t i = 0; i < n; ++i) {
      mean += data[i * d + t];
    }
    mean /= static_cast<double>(n);
    EXPECT_NEAR(c[t], mean, 1e-3 * (1.0 + std::fabs(mean))) << "dim " << t;
  }
}

TEST(clustering_test, emeans_angular_centroids_unit_norm) {
  const uint32_t d = 64;
  auto data = MakeClusters(d, 40, 20);
  const size_t n = 40 * 20;
  const uint32_t k = 32;
  for (const auto metric : {VectorMetric::Cosine, VectorMetric::InnerProduct}) {
    auto rows = data;
    if (metric == VectorMetric::Cosine) {
      NormalizeRows(rows.data(), n, d);
    }
    auto c = TrainCentroids(metric, rows.data(), n, k, d, /*seed=*/7,
                            /*niter=*/2, /*nredo=*/1, ClusteringAlgo::EMeans);
    ASSERT_EQ(c.size(), static_cast<size_t>(k) * d);
    for (uint32_t j = 0; j < k; ++j) {
      double s = 0.0;
      for (uint32_t t = 0; t < d; ++t) {
        const double v = c[static_cast<size_t>(j) * d + t];
        s += v * v;
      }
      EXPECT_NEAR(std::sqrt(s), 1.0, 1e-3)
        << "metric " << static_cast<int>(metric) << " centroid " << j;
    }
  }
}

TEST(clustering_test, superemeans_matches_lloyd_quality_and_is_deterministic) {
  for (const uint32_t d : {48U, 64U}) {
    const size_t nclusters = 64, per = 20;
    auto data = MakeClusters(d, nclusters, per);
    const size_t n = nclusters * per;
    const uint32_t k = 64;
    auto pruned = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d,
                                 /*seed=*/1234, /*niter=*/3, /*nredo=*/1,
                                 ClusteringAlgo::SuperEMeans);
    auto lloyd = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d,
                                /*seed=*/1234, /*niter=*/25, /*nredo=*/1,
                                ClusteringAlgo::Lloyd);
    ASSERT_EQ(pruned.size(), static_cast<size_t>(k) * d);
    for (float x : pruned) {
      ASSERT_TRUE(std::isfinite(x));
    }
    const double obj_pruned =
      KMeansObjective(data.data(), n, pruned.data(), k, d);
    const double obj_lloyd =
      KMeansObjective(data.data(), n, lloyd.data(), k, d);
    EXPECT_LE(obj_pruned, 1.1 * obj_lloyd)
      << "d=" << d << " superemeans=" << obj_pruned << " lloyd=" << obj_lloyd;

    auto again = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, k, d, 1234,
                                3, 1, ClusteringAlgo::SuperEMeans);
    ASSERT_EQ(pruned.size(), again.size());
    EXPECT_EQ(0, std::memcmp(pruned.data(), again.data(),
                             pruned.size() * sizeof(float)))
      << "d=" << d;
  }
}

TEST(clustering_test, superemeans_single_centroid_is_the_mean) {
  const uint32_t d = 48;
  auto data = MakeClusters(d, 8, 50);
  const size_t n = data.size() / d;
  auto c = TrainCentroids(VectorMetric::L2Sqr, data.data(), n, /*k=*/1, d,
                          /*seed=*/5, /*niter=*/2, /*nredo=*/1,
                          ClusteringAlgo::SuperEMeans);
  ASSERT_EQ(c.size(), d);
  for (uint32_t t = 0; t < d; ++t) {
    double mean = 0;
    for (size_t i = 0; i < n; ++i) {
      mean += data[i * d + t];
    }
    mean /= static_cast<double>(n);
    EXPECT_NEAR(c[t], mean, 1e-3 * (1.0 + std::fabs(mean))) << "dim " << t;
  }
}

TEST(clustering_test, superemeans_angular_centroids_unit_norm) {
  const uint32_t d = 64;
  auto data = MakeClusters(d, 40, 20);
  const size_t n = 40 * 20;
  const uint32_t k = 32;
  for (const auto metric : {VectorMetric::Cosine, VectorMetric::InnerProduct}) {
    auto rows = data;
    if (metric == VectorMetric::Cosine) {
      NormalizeRows(rows.data(), n, d);
    }
    auto c =
      TrainCentroids(metric, rows.data(), n, k, d, /*seed=*/7, /*niter=*/2,
                     /*nredo=*/1, ClusteringAlgo::SuperEMeans);
    ASSERT_EQ(c.size(), static_cast<size_t>(k) * d);
    for (uint32_t j = 0; j < k; ++j) {
      double s = 0.0;
      for (uint32_t t = 0; t < d; ++t) {
        const double v = c[static_cast<size_t>(j) * d + t];
        s += v * v;
      }
      EXPECT_NEAR(std::sqrt(s), 1.0, 1e-3)
        << "metric " << static_cast<int>(metric) << " centroid " << j;
    }
  }
}

TEST(clustering_test, auto_uses_superemeans_from_512_centroids) {
  const auto train = [](const std::vector<float>& data, uint32_t d, uint32_t k,
                        ClusteringAlgo algo) {
    return TrainCentroids(VectorMetric::L2Sqr, data.data(), data.size() / d, k,
                          d, /*seed=*/11, /*niter=*/0, /*nredo=*/1, algo);
  };
  const auto data = MakeClusters(32, 64, 16);
  EXPECT_EQ(train(data, 32, 512, ClusteringAlgo::Auto),
            train(data, 32, 512, ClusteringAlgo::SuperEMeans));
  EXPECT_EQ(train(data, 32, 511, ClusteringAlgo::Auto),
            train(data, 32, 511, ClusteringAlgo::EMeans));
  EXPECT_NE(train(data, 32, 512, ClusteringAlgo::SuperEMeans),
            train(data, 32, 512, ClusteringAlgo::EMeans));
  const auto narrow = MakeClusters(16, 64, 16);
  EXPECT_EQ(train(narrow, 16, 512, ClusteringAlgo::Auto),
            train(narrow, 16, 512, ClusteringAlgo::EMeans));
  EXPECT_EQ(train(narrow, 16, 512, ClusteringAlgo::SuperEMeans),
            train(narrow, 16, 512, ClusteringAlgo::EMeans));
}

// No node ever fans out past max_fanout, so the root is bounded by it: a large
// cap lets the root fan wide toward the leaf count (shallow), a small cap
// square-roots the leaf count down over extra layers (deep).
TEST(centroids_builder_test, root_fanout_capped_at_max_fanout) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/256, /*per_cluster=*/4);

  const auto build = [&](size_t max_fanout) {
    const CentroidsBuildParams params{.posting_size = 4,
                                      .max_fanout = max_fanout};
    const auto builder =
      tests::BuildCentroids(data, d, VectorMetric::L2Sqr, params).builder;
    duckdb::MemoryStream file;
    const auto meta = builder.Serialize(file);
    const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
    const CentroidsTree tree{meta, 0, *input};
    return std::pair{tree.Levels(), tree.Root().size};
  };

  // 256 leaves <= cap -> root fans wide in one shot.
  const auto [levels_hi, root_hi] = build(/*max_fanout=*/4096);
  EXPECT_LE(root_hi, 4096u);
  EXPECT_GT(root_hi, 8u);
  // 256 leaves > cap -> root bounded by the cap, tree goes multi-level.
  const auto [levels_lo, root_lo] = build(/*max_fanout=*/8);
  EXPECT_LE(root_lo, 8u);
  EXPECT_GE(levels_lo, 2u);
  EXPECT_GE(levels_lo, levels_hi);
}

}  // namespace

TEST(ivf_auto_nprobe, grows_with_the_limit_and_the_root_of_the_list_count) {
  EXPECT_EQ(IvfAutoNprobe(1'000'000, 1024, 10), 41u);
  EXPECT_EQ(IvfAutoNprobe(1'000'000, 1024, 100), 82u);
  EXPECT_EQ(IvfAutoNprobe(1'000'000, 1024, 1000), 122u);
  EXPECT_EQ(IvfAutoNprobe(125'000, 1024, 10), 15u);
  EXPECT_EQ(IvfAutoNprobe(125'000, 1024, 100), 29u);
  EXPECT_EQ(IvfAutoNprobe(125'000, 1024, 1000), 44u);
  EXPECT_EQ(IvfAutoNprobe(2000, 16, 50), 25u);
}

TEST(ivf_auto_nprobe, floors_the_limit_at_ten_and_stays_within_the_lists) {
  EXPECT_EQ(IvfAutoNprobe(1'000'000, 1024, 5), 41u);
  EXPECT_EQ(IvfAutoNprobe(1'000'000, 1024, 0), 41u);
  EXPECT_EQ(IvfAutoNprobe(4096, 1024, 1000), 4u);
  EXPECT_EQ(IvfAutoNprobe(0, 1024, 10), 1u);
  EXPECT_EQ(IvfAutoNprobe(2000, 0, 10), 59u);
}

TEST(ivf_auto_nprobe, counts_the_leaves_a_tree_has_when_it_knows_them) {
  EXPECT_EQ(IvfAutoNprobe(64, 16, 50), 4u);
  EXPECT_EQ(IvfAutoNprobe(64, 16, 50, 7), 6u);
  EXPECT_EQ(IvfAutoNprobe(64, 16, 50, 2), 2u);
}

TEST(ivf_search_beam, follows_nprobe_within_the_bounds) {
  EXPECT_EQ(IvfSearchBeam(41, 0, 0), 41u);
  EXPECT_EQ(IvfSearchBeam(1, 0, 0), 1u);
  EXPECT_EQ(IvfSearchBeam(41, 64, 0), 64u);
  EXPECT_EQ(IvfSearchBeam(41, 16, 0), 41u);
  EXPECT_EQ(IvfSearchBeam(41, 0, 8), 8u);
  EXPECT_EQ(IvfSearchBeam(41, 0, 100), 41u);
  EXPECT_EQ(IvfSearchBeam(41, 32, 32), 32u);
  EXPECT_EQ(IvfSearchBeam(41, 64, 16), 16u);
}
