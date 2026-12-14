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

#include <faiss/utils/utils.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <iresearch/common/serializer/binary_serializer.hpp>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/formats/ivf/centroids.hpp>
#include <iresearch/formats/ivf/clustering.hpp>
#include <iresearch/formats/ivf/ivf_reader.hpp>
#include <iresearch/formats/ivf/ivf_writer.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <limits>
#include <numeric>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "index_dir.hpp"
#include "memory_output.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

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

void WriteVectorColumn(const ::tests::IndexDir& dir,
                       duckdb::DatabaseInstance& db, field_id id, uint32_t d,
                       std::span<const float> data) {
  const uint64_t n = data.size() / d;
  const auto atype = duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, d);
  ColWriter w{db, dir.Tracker("seg")};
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
                                std::span<const float> data, uint32_t d) {
  const size_t n = data.size() / d;

  std::vector<float> reordered(data.begin(), data.end());
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d);
  ASSERT_EQ(assigned.ids.size(), n);
  ASSERT_EQ(assigned.perm.size(), n);
  std::vector<size_t> row_cluster(n);
  for (size_t j = 0; j < n; ++j) {
    row_cluster[assigned.perm[j]] = assigned.ids[j];
  }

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

// Build a genuine multi-level tree from an in-memory sample, then assert that
// the on-disk tree (Serialize -> Deserialize -> Search) routes every training
// vector to the exact same leaf id that the build-side AssignCentroids does.
TEST(centroids_builder_test, multilevel_build_search_id_consistency) {
  constexpr uint32_t d = 4;
  // per_cluster (3) <= posting_size (4): each well-separated blob lands in its
  // own leaf, so greedy build-descent and beam search route identically.
  const auto data = MakeClusters(d, /*n_clusters=*/64, /*per_cluster=*/3);
  const size_t n = data.size() / d;

  auto builder = CentroidsBuilder::CreateFromSample(
    data, d, VectorMetric::L2Sqr, DeepParams());
  const size_t n_clusters = builder.NumClusters();

  // Build-side assignment (reorders a copy; perm maps back to original rows).
  auto reordered = data;
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d);
  ASSERT_EQ(assigned.ids.size(), n);
  ASSERT_EQ(assigned.perm.size(), n);
  for (const size_t id : assigned.ids) {
    EXPECT_LT(id, n_clusters);
  }
  // perm is a permutation, and reordered row j is the original row perm[j].
  std::vector<char> seen(n, 0);
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(assigned.perm[j], n);
    EXPECT_EQ(seen[assigned.perm[j]], 0);
    seen[assigned.perm[j]] = 1;
    const float* orig = data.data() + assigned.perm[j] * d;
    const float* row = reordered.data() + j * d;
    EXPECT_EQ(0, std::memcmp(orig, row, d * sizeof(float)));
  }

  // Map original row -> build-side leaf id.
  std::vector<size_t> build_id(n);
  for (size_t j = 0; j < n; ++j) {
    build_id[assigned.perm[j]] = assigned.ids[j];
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
  const auto builder = CentroidsBuilder::CreateFromSample(
    data, d, VectorMetric::L2Sqr, DeepParams());
  duckdb::MemoryStream file;
  file.Write<uint8_t>(1);
  const auto meta = builder.Serialize(file);
  const auto empty = CentroidsBuilder::CreateFromSample(
                       {}, d, VectorMetric::L2Sqr, {.posting_size = 1024})
                       .Serialize(file);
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
  duckdb::DuckDB db = ::tests::NewInstance();
  ::tests::IndexDir dir{*db.instance, TestEnv::MemoryRoot()};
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

// The optional gathered-centroid span returns, per vector, the same centroid
// Search reports for that vector's leaf.
TEST(centroids_builder_test, gathered_centroid_matches_search) {
  constexpr uint32_t d = 4;
  const auto data = MakeClusters(d, /*n_clusters=*/32, /*per_cluster=*/3);
  const size_t n = data.size() / d;

  auto builder = CentroidsBuilder::CreateFromSample(
    data, d, VectorMetric::L2Sqr, DeepParams());

  auto reordered = data;
  std::vector<std::span<const float>> gathered(n);
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d, gathered);

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  for (size_t j = 0; j < n; ++j) {
    ASSERT_EQ(gathered[j].size(), d);
    const std::span<const float> q{data.data() + assigned.perm[j] * d, d};
    std::vector<uint32_t> ids;
    ManagedVector<float> cens{{IResourceManager::gNoop}};
    tree.Search(q, in, /*nprobe=*/1, ids, &cens);
    ASSERT_EQ(ids.size(), 1u);
    ASSERT_EQ(cens.size(), d);
    EXPECT_EQ(0,
              std::memcmp(cens.data(), gathered[j].data(), d * sizeof(float)));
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
// the mean as its gathered centroid, and the on-disk tree searches back to id
// 0. This is the centroid residual quantizers (PQ/RaBitQ) rely on.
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

  auto builder = CentroidsBuilder::CreateFromSample(
    data, d, VectorMetric::L2Sqr, {.posting_size = 1024});
  EXPECT_EQ(builder.NumClusters(), 1u);

  auto reordered = data;
  std::vector<std::span<const float>> cents(n);
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d, cents);
  for (size_t j = 0; j < n; ++j) {
    EXPECT_EQ(assigned.ids[j], 0u);
    ASSERT_EQ(cents[j].size(), d);
    for (uint32_t k = 0; k < d; ++k) {
      EXPECT_NEAR(cents[j][k], mean[k], 1e-3f) << "row " << j << " dim " << k;
    }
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

TEST(centroids_builder_test, create_small_dataset_builds_no_centroids) {
  constexpr uint32_t d = 4;
  constexpr uint64_t n = 8;
  constexpr field_id kVec = 1;
  const auto data = MakeRowMajor(d, n);

  duckdb::DuckDB db = ::tests::NewInstance();
  ::tests::IndexDir dir{*db.instance, TestEnv::MemoryRoot()};
  WriteVectorColumn(dir, *db.instance, kVec, d, data);

  auto meta = dir.ReadMeta("seg");
  SegmentReader r{
    dir.Db(),
    format_utils::OpenInput(dir.Fs(), dir.Root(), FileName("seg", kColFile),
                            dir.Written("seg").Size(kColFile),
                            duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta)};
  const auto* col = r.Column(kVec);
  ASSERT_NE(col, nullptr);

  auto builder = CentroidsBuilder::Create(*col, r.Ctx(), n, VectorMetric::L2Sqr,
                                          d, {.posting_size = 1024});
  EXPECT_EQ(builder.NumClusters(), 1u);
  EXPECT_EQ(BuiltRootSize(builder), 0u);
  ExpectQueriesRouteToTrueNn(builder, data, d);
}

TEST(centroids_builder_test,
     create_small_dataset_min_train_sample_one_centroid) {
  constexpr uint32_t d = 4;
  constexpr uint64_t n = 8;
  constexpr field_id kVec = 1;
  const auto data = MakeRowMajor(d, n);

  duckdb::DuckDB db = ::tests::NewInstance();
  ::tests::IndexDir dir{*db.instance, TestEnv::MemoryRoot()};
  WriteVectorColumn(dir, *db.instance, kVec, d, data);

  auto meta = dir.ReadMeta("seg");
  SegmentReader r{
    dir.Db(),
    format_utils::OpenInput(dir.Fs(), dir.Root(), FileName("seg", kColFile),
                            dir.Written("seg").Size(kColFile),
                            duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta)};
  const auto* col = r.Column(kVec);
  ASSERT_NE(col, nullptr);

  auto builder =
    CentroidsBuilder::Create(*col, r.Ctx(), n, VectorMetric::L2Sqr, d,
                             {.posting_size = 1024, .min_train_sample = 256});
  EXPECT_EQ(builder.NumClusters(), 1u);
  EXPECT_GE(BuiltRootSize(builder), 1u);
  ExpectQueriesRouteToTrueNn(builder, data, d);
}

// Cosine build must route consistently after the "normalize the sample once in
// the builder" change: the tree is trained/assigned on unit-normalized vectors
// while AssignCentroids/Search operate on the raw vectors (direction-only
// routing against unit centroids), and both must pick the same leaf.
TEST(centroids_builder_test, cosine_multilevel_build_search_id_consistency) {
  constexpr uint32_t d = 16;
  const auto data = MakeDirClusters(d, /*n_clusters=*/16, /*per_cluster=*/3);
  const size_t n = data.size() / d;

  auto builder = CentroidsBuilder::CreateFromSample(
    data, d, VectorMetric::Cosine, DeepParams());
  const size_t n_clusters = builder.NumClusters();

  auto reordered = data;
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d);
  ASSERT_EQ(assigned.ids.size(), n);
  std::vector<size_t> build_id(n);
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(assigned.ids[j], n_clusters);
    build_id[assigned.perm[j]] = assigned.ids[j];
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

// Cosine at k >= 4096 takes the SuperKMeans branch (on already-normalized
// input) and re-normalizes the centroids; below that it uses spherical
// Clustering. Both must yield unit-norm centroids (empty clusters may stay
// zero).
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

  train(/*n=*/2000, /*k=*/64);     // spherical Clustering path
  train(/*n=*/16384, /*k=*/4096);  // SuperKMeans path (k >= threshold)
}

// Regression: a genuine >=3-layer tree must route every vector to the same leaf
// id on the deserialized tree as the build-side AssignCentroids. A small
// max_fanout square-roots the leaf count down over several layers, exercising
// the descent leaf-id numbering across >=3 layers (the 2-layer case is covered
// by multilevel_build_search_id_consistency).
TEST(centroids_builder_test, three_level_build_search_id_consistency) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/256, /*per_cluster=*/1);
  const size_t n = data.size() / d;

  const CentroidsBuildParams params{.posting_size = 1, .max_fanout = 4};
  auto builder =
    CentroidsBuilder::CreateFromSample(data, d, VectorMetric::L2Sqr, params);
  const size_t n_clusters = builder.NumClusters();

  auto reordered = data;
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d);
  ASSERT_EQ(assigned.ids.size(), n);
  std::vector<size_t> build_id(n);
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(assigned.ids[j], n_clusters);
    build_id[assigned.perm[j]] = assigned.ids[j];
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
    const auto builder = CentroidsBuilder::CreateFromSample(
      sample, d, VectorMetric::L2Sqr, params);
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
  auto builder =
    CentroidsBuilder::CreateFromSample(data, d, VectorMetric::L2Sqr, params);

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  // Enumerate every leaf id + centroid via an all-covering probe.
  std::vector<uint32_t> leaf_ids;
  ManagedVector<float> leaf_cens{{IResourceManager::gNoop}};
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
  ASSERT_EQ(rotation.A.size(), size_t{d} * d);

  for (uint32_t i = 0; i < d; ++i) {
    for (uint32_t j = i; j < d; ++j) {
      double dot = 0.0;
      for (uint32_t t = 0; t < d; ++t) {
        dot += static_cast<double>(rotation.A[size_t{i} * d + t]) *
               rotation.A[size_t{j} * d + t];
      }
      ASSERT_NEAR(dot, i == j ? 1.0 : 0.0, 2e-3) << "i=" << i << " j=" << j;
    }
  }

  std::vector<float> rotated(data.size());
  rotation.apply_noalloc(n, data.data(), rotated.data());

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
  rotation.apply_noalloc(1, data.data(), one.data());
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
  ASSERT_EQ(rotation.A.size(), size_t{d} * d);

  std::vector<float> rotated(data.size());
  rotation.apply_noalloc(n, data.data(), rotated.data());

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
  auto builder =
    CentroidsBuilder::CreateFromSample(data, d, VectorMetric::L2Sqr, params);

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};
  ASSERT_GE(tree.Levels(), 3u);

  const auto n = static_cast<uint32_t>(data.size() / d);
  std::vector<uint32_t> leaf_ids;
  ManagedVector<float> leaf_cens{{IResourceManager::gNoop}};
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
    faiss::matrix_qr(m, n, q.data());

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

// A d>=32 build (SuperKMeans path) with a max_fanout below the leaf count
// yields a genuine multi-level tree whose deserialized Search routes every
// training vector to the same leaf id as build-side AssignCentroids.
// Well-separated blobs make greedy descent and beam search agree.
TEST(centroids_builder_test,
     superkmeans_multilevel_build_search_id_consistency) {
  constexpr uint32_t d = 32;
  const auto data = MakeClusters(d, /*n_clusters=*/1024, /*per_cluster=*/4);
  const size_t n = data.size() / d;
  const size_t target_leaves = 1024;  // ceil(n / posting_size)

  const CentroidsBuildParams params{.posting_size = 4, .max_fanout = 32};
  auto builder =
    CentroidsBuilder::CreateFromSample(data, d, VectorMetric::L2Sqr, params);
  const size_t n_clusters = builder.NumClusters();
  // A flat build would have exactly `target_leaves` centroids; the extra rows
  // are the interior layers, so this confirms the tree really went multi-level.
  EXPECT_GT(n_clusters, target_leaves);

  auto reordered = data;
  auto assigned =
    builder.AssignCentroids({reordered.data(), reordered.size()}, d);
  ASSERT_EQ(assigned.ids.size(), n);
  std::vector<size_t> build_id(n);
  for (size_t j = 0; j < n; ++j) {
    ASSERT_LT(assigned.ids[j], n_clusters);
    build_id[assigned.perm[j]] = assigned.ids[j];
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

// No node ever fans out past max_fanout, so the root is bounded by it: a large
// cap lets the root fan wide toward the leaf count (shallow), a small cap
// square-roots the leaf count down over extra layers (deep).
TEST(centroids_builder_test, root_fanout_capped_at_max_fanout) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/256, /*per_cluster=*/4);

  const auto build = [&](size_t max_fanout) {
    const CentroidsBuildParams params{.posting_size = 4,
                                      .max_fanout = max_fanout};
    auto builder =
      CentroidsBuilder::CreateFromSample(data, d, VectorMetric::L2Sqr, params);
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

TEST(centroids_builder_test, unset_fanout_keeps_the_root_within_1024) {
  constexpr uint32_t d = 8;
  const auto data = MakeClusters(d, /*n_clusters=*/1500, /*per_cluster=*/2);
  const auto root = [&](size_t max_fanout) {
    return BuiltRootSize(CentroidsBuilder::CreateFromSample(
      data, d, VectorMetric::L2Sqr,
      {.posting_size = 2, .max_fanout = max_fanout}));
  };
  EXPECT_LE(root(0), 1024u);
  EXPECT_GT(root(std::numeric_limits<uint32_t>::max()), 1024u);
}

TEST(centroids_builder_test,
     root_holds_every_list_a_capped_posting_size_needs) {
  constexpr uint32_t d = 4;
  constexpr uint64_t n = 100003;
  constexpr size_t kCap = 626;
  constexpr field_id kVec = 1;
  const auto data = MakeRowMajor(d, n);

  duckdb::DuckDB db = ::tests::NewInstance();
  ::tests::IndexDir dir{*db.instance, TestEnv::MemoryRoot()};
  WriteVectorColumn(dir, *db.instance, kVec, d, data);

  auto meta = dir.ReadMeta("seg");
  SegmentReader r{
    dir.Db(),
    format_utils::OpenInput(dir.Fs(), dir.Root(), FileName("seg", kColFile),
                            dir.Written("seg").Size(kColFile),
                            duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta)};
  const auto* col = r.Column(kVec);
  ASSERT_NE(col, nullptr);

  const auto builder =
    CentroidsBuilder::Create(*col, r.Ctx(), n, VectorMetric::L2Sqr, d,
                             {.posting_size = (n + kCap - 1) / kCap,
                              .max_fanout = kCap,
                              .sample_factor = 0.2});
  const auto root = BuiltRootSize(builder);
  EXPECT_LE(root, kCap);
  EXPECT_GT(root, kCap / 2);
}

}  // namespace

TEST(ivf_auto_nprobe, grows_with_the_limit_and_the_root_of_the_list_count) {
  EXPECT_EQ(IvfAutoNprobe(977, 10), 41u);
  EXPECT_EQ(IvfAutoNprobe(977, 100), 82u);
  EXPECT_EQ(IvfAutoNprobe(977, 1000), 122u);
  EXPECT_EQ(IvfAutoNprobe(123, 10), 15u);
  EXPECT_EQ(IvfAutoNprobe(123, 100), 29u);
  EXPECT_EQ(IvfAutoNprobe(123, 1000), 44u);
  EXPECT_EQ(IvfAutoNprobe(125, 50), 25u);
}

TEST(ivf_auto_nprobe, floors_the_limit_at_ten_and_stays_within_the_lists) {
  EXPECT_EQ(IvfAutoNprobe(977, 5), 41u);
  EXPECT_EQ(IvfAutoNprobe(977, 0), 41u);
  EXPECT_EQ(IvfAutoNprobe(4, 1000), 4u);
  EXPECT_EQ(IvfAutoNprobe(2000, 10), 59u);
  EXPECT_EQ(IvfAutoNprobe(7, 50), 6u);
  EXPECT_EQ(IvfAutoNprobe(2, 50), 2u);
}

TEST(ivf_auto_nprobe, probes_one_list_of_a_segment_without_lists) {
  EXPECT_EQ(IvfAutoNprobe(0, 10), 1u);
  EXPECT_EQ(IvfAutoNprobe(1, 1000), 1u);
}

TEST(ivf_posting_size, uses_a_set_size_as_written) {
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 9216}, 300, 0), 300u);
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 9216, .group_rows = 1024},
                           7, std::numeric_limits<uint32_t>::max()),
            7u);
}

TEST(ivf_posting_size, balances_the_centroids_against_the_scanned_lists) {
  constexpr auto kNoBound = std::numeric_limits<uint32_t>::max();
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 9216}, 0, kNoBound), 160u);
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 768}, 0, kNoBound), 512u);
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 524}, 0, kNoBound), 608u);
  EXPECT_EQ(IvfPostingSize(1'000'000, 1536, {.bytes = 9216}, 0, kNoBound),
            288u);
  EXPECT_EQ(IvfPostingSize(4'000'000, 1536, {.bytes = 9216}, 0, kNoBound),
            608u);
}

TEST(ivf_posting_size, ignores_the_dimension_when_the_scan_cost_follows_it) {
  for (const uint32_t d : {128u, 384u, 768u, 1536u}) {
    EXPECT_EQ(IvfPostingSize(250'000, d, {.bytes = 6 * d}, 0,
                             std::numeric_limits<uint32_t>::max()),
              160u)
      << d;
  }
}

TEST(ivf_posting_size, never_splits_a_list_below_a_scan_group) {
  constexpr auto kNoBound = std::numeric_limits<uint32_t>::max();
  EXPECT_EQ(IvfPostingSize(250'000, 768, {.bytes = 6144, .group_rows = 1024}, 0,
                           kNoBound),
            1024u);
  EXPECT_EQ(
    IvfPostingSize(250'000, 768, {.bytes = 588, .group_rows = 32}, 0, kNoBound),
    416u);
}

TEST(ivf_posting_size, stays_within_bounds) {
  constexpr auto kNoBound = std::numeric_limits<uint32_t>::max();
  EXPECT_EQ(IvfPostingSize(0, 128, {.bytes = 512}, 0, kNoBound), 64u);
  EXPECT_EQ(IvfPostingSize(1000, 128, {.bytes = 512}, 0, kNoBound), 64u);
  EXPECT_EQ(IvfPostingSize(100'000'000, 1536, {.bytes = 16}, 0, kNoBound),
            8192u);
}

TEST(ivf_posting_size, grows_to_keep_the_lists_within_the_centroid_bound) {
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 9216}, 0, 1000), 256u);
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 9216}, 0, 100'000), 160u);
  EXPECT_EQ(IvfPostingSize(250'000'000, 1536, {.bytes = 9216}, 0, 1000), 8192u);
  EXPECT_EQ(IvfPostingSize(250'000, 1536, {.bytes = 9216}, 0, 0), 160u);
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
