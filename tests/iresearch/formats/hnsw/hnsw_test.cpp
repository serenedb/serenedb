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
#include <absl/cleanup/cleanup.h>
#include <absl/functional/function_ref.h>
#include <absl/random/distributions.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cmath>
#include <numeric>
#include <random>
#include <string_view>
#include <thread>
#include <tuple>
#include <vector>

#include "iresearch/formats/hnsw/graph.hpp"
#include "iresearch/formats/hnsw/reader.hpp"
#include "iresearch/formats/index_meta.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/ann/family.hpp"
#include "iresearch/search/filters/vector_similarity.hpp"
#include "iresearch/search/scorers/vector_similarity.hpp"
#include "iresearch/search/top/doc_collector.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/vector/array.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/search/filters/test_case_base.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

inline constexpr irs::field_id kVec = 1;
inline constexpr uint32_t kDim = 8;

void SetAnn(tests::IndexOptions& opts, irs::AnnInfo ann) {
  irs::AnnFieldsByColumn anns;
  anns[ann.column_id].push_back(ann.index_id);
  opts.fields = tests::FieldOptions(
    [ann = std::move(ann)](irs::field_id id) {
      irs::ColumnOptions col;
      if (id == ann.index_id) {
        col.ann_info = ann;
      }
      return col;
    },
    duckdb::DEFAULT_ROW_GROUP_SIZE, std::move(anns));
}

tests::IndexOptions MakeWriterOptions(irs::VectorMetric metric,
                                      irs::VectorQuantization quant,
                                      uint32_t nb_bits = 0, uint32_t d = kDim) {
  tests::IndexOptions opts;
  SetAnn(opts, irs::AnnInfo{
                 .kind = irs::AnnKind::Hnsw,
                 .index_id = kVec,
                 .column_id = kVec,
                 .d = static_cast<int>(d),
                 .metric = metric,
                 .quant = {.kind = quant, .nb_bits = nb_bits},
                 .m = 8,
                 .ef_construction = 64,
               });
  return opts;
}

std::vector<irs::TrackedVector<float>> MakeVectors(size_t n, uint32_t seed,
                                                   uint32_t d = kDim) {
  std::mt19937 rng{seed};
  std::uniform_real_distribution<float> dist{-1.f, 1.f};
  std::vector<irs::TrackedVector<float>> out;
  out.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    irs::TrackedVector<float> v(d);
    for (auto& x : v) {
      x = dist(rng);
    }
    out.push_back(std::move(v));
  }
  return out;
}

void WriteVectorAt(irs::ColWriter& cs, irs::doc_id_t doc,
                   const irs::TrackedVector<float>& vec) {
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, vec.size());
  auto& cw = cs.OpenColumn(kVec, vtype);
  duckdb::Vector v{vtype, 1};
  auto& child = duckdb::ArrayVector::GetChildMutable(v);
  auto* data = duckdb::FlatVector::GetDataMutable<float>(child);
  std::ranges::copy(vec, data);
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  duckdb::FlatVector::ValidityMutable(child).SetAllValid(vec.size());
  duckdb::FlatVector::SetSize(v, 1);
  cw.Append(doc, v, /*count=*/1);
}

void WriteNullAt(irs::ColWriter& cs, irs::doc_id_t doc, float payload) {
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim);
  auto& cw = cs.OpenColumn(kVec, vtype);
  duckdb::Vector v{vtype, 1};
  auto& child = duckdb::ArrayVector::GetChildMutable(v);
  auto* data = duckdb::FlatVector::GetDataMutable<float>(child);
  std::fill_n(data, kDim, payload);
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  duckdb::FlatVector::ValidityMutable(v).SetInvalid(0);
  duckdb::FlatVector::ValidityMutable(child).SetAllValid(kDim);
  duckdb::FlatVector::SetSize(v, 1);
  cw.Append(doc, v, /*count=*/1);
}

tests::Reader BuildIndex(const tests::IndexDir& dir,
                         const std::vector<irs::TrackedVector<float>>& vecs,
                         irs::VectorMetric metric,
                         irs::VectorQuantization quant, uint32_t nb_bits = 0) {
  dir.Clear();
  const auto options = MakeWriterOptions(metric, quant, nb_bits);
  auto writer = dir.Session(options);
  for (const auto& vec : vecs) {
    auto doc = writer.Insert();
    WriteVectorAt(*doc.Columns(), doc.DocId(), vec);
  }
  dir.Commit(writer);
  return dir.Read();
}

irs::ByVectorSimilarity MakeKnnFilter(const irs::TrackedVector<float>& query,
                                      irs::VectorMetric metric,
                                      irs::VectorQuantization quant,
                                      uint32_t ef) {
  irs::ByVectorSimilarity filter;
  *filter.mutable_field_id() = kVec;
  auto& opts = *filter.mutable_options();
  opts.query.assign(query.begin(), query.end());
  opts.column_id = kVec;
  opts.ann_id = kVec;
  opts.metric = metric;
  opts.quant = quant;
  opts.nprobe = ef;
  opts.ef_search = ef;
  return filter;
}

std::vector<irs::doc_id_t> BruteForceTopK(
  const std::vector<irs::TrackedVector<float>>& vecs,
  const irs::TrackedVector<float>& query, irs::VectorMetric metric, size_t k) {
  std::vector<std::pair<float, irs::doc_id_t>> scored;
  scored.reserve(vecs.size());
  for (size_t i = 0; i < vecs.size(); ++i) {
    float s = 0;
    irs::Resolve(metric, [&]<irs::VectorMetric M>() {
      s = irs::ComputeDistance<M>(query.data(), vecs[i].data(),
                                  static_cast<uint16_t>(query.size()));
    });
    scored.emplace_back(s, i);
  }
  std::ranges::sort(
    scored, [](const auto& l, const auto& r) { return l.first > r.first; });
  std::vector<irs::doc_id_t> out;
  for (size_t i = 0; i < std::min(k, scored.size()); ++i) {
    out.push_back(scored[i].second);
  }
  return out;
}

std::vector<irs::doc_id_t> RunKnn(const tests::Reader& reader,
                                  irs::ByVectorSimilarity& filter,
                                  size_t k = 128) {
  irs::VectorSimilarityScorer scorer;
  irs::StatsArena stats_arena{duckdb::Allocator::DefaultAllocator()};
  irs::PreparedCollector collector_tree{filter, scorer, stats_arena, 1};
  std::vector<irs::QueryBuilder::ptr> queries;
  queries.reserve(reader.size());
  for (auto& segment : reader) {
    queries.emplace_back(
      irs::PrepareMasked(filter, segment, {.collector = collector_tree.Get()}));
  }
  collector_tree.Finish();

  std::vector<irs::ScoreDoc> hits(k);
  std::atomic<irs::score_t> score_threshold{
    std::numeric_limits<irs::score_t>::lowest()};
  irs::LoserScoreCollector collector{score_threshold, std::span{hits}};
  irs::ColumnArgsFetcher fetcher;
  uint32_t seg_idx = 0;
  for (auto& query : queries) {
    fetcher.Clear();
    collector.SetSegment(seg_idx++);
    if (!query) {
      continue;
    }
    auto ann = irs::ann::MakeRoot(*query, {
                                            .scorer = scorer,
                                            .fetcher = fetcher,
                                            .k = static_cast<uint32_t>(k),
                                          });
    EXPECT_TRUE(ann);
    if (!ann) {
      continue;
    }
    irs::ann::SharedFloor floor{static_cast<uint32_t>(k)};
    irs::ann::Collector candidates{floor, static_cast<uint32_t>(k)};
    ann->Run(candidates);
    for (const auto& hit : candidates.Flush()) {
      collector.Add(hit.score, hit.doc);
    }
  }
  collector.SortHits();

  std::vector<irs::doc_id_t> docs;
  const auto n = std::min<size_t>(collector.TotalMatches(), k);
  docs.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    docs.push_back(hits[i].doc);
  }
  return docs;
}

// (quant, nb_bits, recall floor). TurboQuant needs its bit width spelled out --
// TQ accepts 1-5 -- and estimates a shorter code than the scalar quantizers
// do, so it carries its own floor.
struct HnswQuant {
  irs::VectorQuantization kind;
  uint32_t nb_bits;
  double recall_floor;
};

using HnswParam = std::tuple<irs::VectorMetric, HnswQuant>;

class HnswIndexTest : public ::testing::TestWithParam<HnswParam> {
 protected:
  irs::VectorMetric Metric() const { return std::get<0>(GetParam()); }
  irs::VectorQuantization Quant() const { return std::get<1>(GetParam()).kind; }
  uint32_t NbBits() const { return std::get<1>(GetParam()).nb_bits; }

  tests::IndexOptions WriterOptions() const {
    return MakeWriterOptions(Metric(), Quant(), NbBits());
  }

  void SetUp() override {
    if (Quant() != irs::VectorQuantization::None &&
        Metric() == irs::VectorMetric::L1) {
      GTEST_SKIP() << "l1 supports only quant = none";
    }
  }

  double RecallFloor() const { return std::get<1>(GetParam()).recall_floor; }
};

TEST(HnswGraphFormatTest, OnlyCosineNormalizesTheStoredVectors) {
  std::vector<irs::TrackedVector<float>> vectors(
    2, irs::TrackedVector<float>(kDim));
  vectors.front()[0] = 3.f;
  vectors.front()[1] = -4.f;
  for (const auto metric :
       {irs::VectorMetric::L2Sqr, irs::VectorMetric::Cosine}) {
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    const auto reader =
      BuildIndex(dir, vectors, metric, irs::VectorQuantization::None);
    ASSERT_EQ(1U, reader.size());
    const auto* index = reader[0].Hnsw(kVec);
    ASSERT_NE(nullptr, index);
    const auto& stored = index->Load(irs::Serial).vectors;
    ASSERT_EQ(2 * kDim, stored.size());
    const auto norm = metric == irs::VectorMetric::Cosine ? 5.f : 1.f;
    EXPECT_FLOAT_EQ(3.f / norm, stored[0]);
    EXPECT_FLOAT_EQ(-4.f / norm, stored[1]);
    for (size_t i = 2; i < stored.size(); ++i) {
      EXPECT_EQ(0.f, stored[i]);
    }
  }
}

TEST_P(HnswIndexTest, RecallAgainstBruteForce) {
  const auto metric = Metric();
  constexpr size_t kRows = 500;
  constexpr size_t kK = 10;

  const auto vecs = MakeVectors(kRows, 7);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto reader = BuildIndex(dir, vecs, metric, Quant(), NbBits());
  ASSERT_EQ(1U, reader.size());
  ASSERT_EQ(kRows, reader.Docs());

  const auto* hnsw = (reader)[0].Hnsw(kVec);
  ASSERT_NE(nullptr, hnsw);
  ASSERT_EQ(kDim, hnsw->Header().d);
  ASSERT_EQ(kRows, hnsw->Header().rows);

  size_t total_hits = 0;
  size_t matched = 0;
  const auto queries = MakeVectors(20, 99);
  for (const auto& q : queries) {
    auto filter = MakeKnnFilter(q, metric, Quant(), 128);
    const auto got = RunKnn(reader, filter);
    ASSERT_FALSE(got.empty());
    const auto want = BruteForceTopK(vecs, q, metric, kK);
    for (const auto doc : want) {
      ++total_hits;
      matched += std::ranges::find(got, doc) != got.end() ? 1 : 0;
    }
  }
  const double recall =
    static_cast<double>(matched) / static_cast<double>(total_hits);
  EXPECT_GE(recall, RecallFloor())
    << "recall " << recall << " for metric " << static_cast<int>(metric)
    << " quant " << static_cast<int>(Quant());
}

TEST_P(HnswIndexTest, RecallAcrossManyRowBatches) {
  const auto metric = Metric();
  constexpr size_t kRows = 5 * STANDARD_VECTOR_SIZE + 37;
  constexpr size_t kK = 10;
  constexpr uint32_t kEf = 64;

  const auto vecs = MakeVectors(kRows, 21);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto reader = BuildIndex(dir, vecs, metric, Quant(), NbBits());
  ASSERT_EQ(kRows, reader.Docs());

  size_t total_hits = 0;
  size_t matched = 0;
  const auto queries = MakeVectors(200, 5);
  for (const auto& q : queries) {
    auto filter = MakeKnnFilter(q, metric, Quant(), kEf);
    const auto got = RunKnn(reader, filter);
    ASSERT_FALSE(got.empty());
    const auto want = BruteForceTopK(vecs, q, metric, kK);
    for (const auto doc : want) {
      ++total_hits;
      matched += std::ranges::find(got, doc) != got.end() ? 1 : 0;
    }
  }
  const double recall =
    static_cast<double>(matched) / static_cast<double>(total_hits);
  EXPECT_GE(recall, RecallFloor())
    << "recall " << recall << " for metric " << static_cast<int>(metric)
    << " quant " << static_cast<int>(Quant());
}

// Two segments merged into one. The writer adopts the larger segment's graph
// and inserts the smaller one as a delta instead of rebuilding, so the merged
// index must still answer as well as one built from scratch over the same rows.
TEST_P(HnswIndexTest, MergeReusesDonorGraph) {
  const auto metric = Metric();
  constexpr size_t kBig = 1600;
  constexpr size_t kSmall = 400;
  constexpr size_t kK = 10;

  auto vecs = MakeVectors(kBig + kSmall, 31);

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto options = WriterOptions();
  auto writer = dir.Session(options);
  for (const size_t bound : {kBig, kBig + kSmall}) {
    auto& trx = writer;
    for (size_t i = bound == kBig ? 0 : kBig; i < bound; ++i) {
      auto doc = trx.Insert();
      WriteVectorAt(*doc.Columns(), doc.DocId(), vecs[i]);
    }
    dir.Commit(writer);
  }
  ASSERT_EQ(2U, dir.Read().size());

  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
            options);
  auto merged = dir.Read();
  ASSERT_EQ(1U, merged.size());
  ASSERT_EQ(kBig + kSmall, merged.Docs());

  tests::IndexDir fresh_dir{TestEnv::MemoryRoot()};
  auto fresh = BuildIndex(fresh_dir, vecs, metric, Quant(), NbBits());

  size_t total = 0;
  size_t hit_merged = 0;
  size_t hit_fresh = 0;
  const auto queries = MakeVectors(20, 77);
  for (const auto& q : queries) {
    auto f1 = MakeKnnFilter(q, metric, Quant(), 128);
    auto f2 = MakeKnnFilter(q, metric, Quant(), 128);
    const auto got_merged = RunKnn(merged, f1);
    const auto got_fresh = RunKnn(fresh, f2);
    ASSERT_FALSE(got_merged.empty());
    for (const auto doc : BruteForceTopK(vecs, q, metric, kK)) {
      ++total;
      hit_merged += std::ranges::find(got_merged, doc) != got_merged.end();
      hit_fresh += std::ranges::find(got_fresh, doc) != got_fresh.end();
    }
  }
  const double recall_merged =
    static_cast<double>(hit_merged) / static_cast<double>(total);
  const double recall_fresh =
    static_cast<double>(hit_fresh) / static_cast<double>(total);
  EXPECT_GE(recall_merged, RecallFloor())
    << "merged recall " << recall_merged << " metric "
    << static_cast<int>(metric) << " quant " << static_cast<int>(Quant());
  EXPECT_GE(recall_merged, recall_fresh * 0.9)
    << "merged " << recall_merged << " vs rebuilt " << recall_fresh;
}

TEST_P(HnswIndexTest, NullRowsStayOutOfTrainingAndResults) {
  const auto metric = Metric();
  constexpr size_t kNulls = STANDARD_VECTOR_SIZE + 1;
  constexpr size_t kRows = 500;
  constexpr size_t kK = 10;
  const auto vecs = MakeVectors(2 * kRows, 41);

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto options = WriterOptions();
  auto writer = dir.Session(options);
  const auto write_part = [&](size_t part) {
    auto& trx = writer;
    for (size_t i = 0; i < kNulls; ++i) {
      auto doc = trx.Insert();
      WriteNullAt(*doc.Columns(), doc.DocId(), 50.f);
    }
    for (size_t i = part * kRows; i < (part + 1) * kRows; ++i) {
      auto doc = trx.Insert();
      WriteVectorAt(*doc.Columns(), doc.DocId(), vecs[i]);
    }
    dir.Commit(writer);
  };
  std::vector<irs::doc_id_t> docs(vecs.size());
  for (size_t i = 0; i < vecs.size(); ++i) {
    docs[i] = (i / kRows + 1) * kNulls + i;
  }

  const auto queries = MakeVectors(20, 43);
  const auto check = [&](const tests::Reader& reader, size_t count,
                         std::string_view stage) {
    const std::span<const irs::TrackedVector<float>> rows{vecs.data(), count};
    const std::span<const irs::doc_id_t> want_docs{docs.data(), count};
    size_t total = 0;
    size_t matched = 0;
    for (const auto& q : queries) {
      auto filter = MakeKnnFilter(q, metric, Quant(), 128);
      const auto got = RunKnn(reader, filter);
      ASSERT_FALSE(got.empty()) << stage;
      for (const auto doc : got) {
        ASSERT_NE(std::ranges::find(want_docs, doc), want_docs.end())
          << stage << ": doc " << doc << " has no vector";
      }
      const std::vector<irs::TrackedVector<float>> owned(rows.begin(),
                                                         rows.end());
      for (const auto ordinal : BruteForceTopK(owned, q, metric, kK)) {
        ++total;
        const auto doc = want_docs[ordinal];
        matched += std::ranges::find(got, doc) != got.end() ? 1 : 0;
      }
    }
    EXPECT_GE(static_cast<double>(matched) / static_cast<double>(total),
              RecallFloor())
      << stage << " metric " << static_cast<int>(metric) << " quant "
      << static_cast<int>(Quant());
  };

  write_part(0);
  auto flushed = dir.Read();
  ASSERT_EQ(1U, flushed.size());
  check(flushed, kRows, "flush");

  write_part(1);
  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
            options);
  auto merged = dir.Read();
  ASSERT_EQ(1U, merged.size());
  check(merged, vecs.size(), "merge");
}

// Eight equal segments merged at once: the shape a CREATE INDEX actually
// produces, since it flushes one tail segment per DuckDB sink thread. Only the
// largest is adopted, so seven eighths of the rows come back through the delta
// insert -- the case where a merge does the most work and has the most room to
// come out worse than a rebuild.
TEST_P(HnswIndexTest, MergeOfManySourcesMatchesRebuild) {
  const auto metric = Metric();
  constexpr size_t kSegments = 8;
  constexpr size_t kPerSegment = 250;
  constexpr size_t kRows = kSegments * kPerSegment;
  constexpr size_t kK = 10;

  auto vecs = MakeVectors(kRows, 41);

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto options = WriterOptions();
  auto writer = dir.Session(options);
  for (size_t seg = 0; seg < kSegments; ++seg) {
    auto& trx = writer;
    for (size_t i = seg * kPerSegment; i < (seg + 1) * kPerSegment; ++i) {
      auto doc = trx.Insert();
      WriteVectorAt(*doc.Columns(), doc.DocId(), vecs[i]);
    }
    dir.Commit(writer);
  }
  ASSERT_EQ(kSegments, dir.Read().size());

  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
            options);
  auto merged = dir.Read();
  ASSERT_EQ(1U, merged.size());
  ASSERT_EQ(kRows, merged.Docs());

  tests::IndexDir fresh_dir{TestEnv::MemoryRoot()};
  auto fresh = BuildIndex(fresh_dir, vecs, metric, Quant(), NbBits());

  size_t total = 0;
  size_t hit_merged = 0;
  size_t hit_fresh = 0;
  const auto queries = MakeVectors(25, 4242);
  for (const auto& q : queries) {
    auto f1 = MakeKnnFilter(q, metric, Quant(), 128);
    auto f2 = MakeKnnFilter(q, metric, Quant(), 128);
    const auto got_merged = RunKnn(merged, f1);
    const auto got_fresh = RunKnn(fresh, f2);
    ASSERT_FALSE(got_merged.empty());
    for (const auto doc : BruteForceTopK(vecs, q, metric, kK)) {
      ++total;
      hit_merged += std::ranges::find(got_merged, doc) != got_merged.end();
      hit_fresh += std::ranges::find(got_fresh, doc) != got_fresh.end();
    }
  }
  const double recall_merged =
    static_cast<double>(hit_merged) / static_cast<double>(total);
  const double recall_fresh =
    static_cast<double>(hit_fresh) / static_cast<double>(total);
  EXPECT_GE(recall_merged, RecallFloor())
    << "merged recall " << recall_merged << " metric "
    << static_cast<int>(metric) << " quant " << static_cast<int>(Quant());
  EXPECT_GE(recall_merged, recall_fresh * 0.9)
    << "merged " << recall_merged << " vs rebuilt " << recall_fresh;
}

TEST_P(HnswIndexTest, SerializedGraphSurvivesReopen) {
  const auto metric = Metric();
  const auto vecs = MakeVectors(200, 11);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto reader = BuildIndex(dir, vecs, metric, Quant(), NbBits());

  auto filter = MakeKnnFilter(vecs[0], metric, Quant(), 64);
  const auto first = RunKnn(reader, filter);
  ASSERT_FALSE(first.empty());
  const auto reopened_dir = dir.Reopen();
  auto reopened = reopened_dir.Read();
  auto filter2 = MakeKnnFilter(vecs[0], metric, Quant(), 64);
  const auto second = RunKnn(reopened, filter2);
  EXPECT_EQ(first, second);
}

TEST_P(HnswIndexTest, QueryVectorFindsItself) {
  const auto metric = Metric();
  const auto vecs = MakeVectors(300, 13);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto reader = BuildIndex(dir, vecs, metric, Quant(), NbBits());

  size_t found = 0;
  for (size_t i = 0; i < vecs.size(); i += 25) {
    auto filter = MakeKnnFilter(vecs[i], metric, Quant(), 64);
    const auto got = RunKnn(reader, filter);
    const irs::doc_id_t self = i;
    found += std::ranges::find(got, self) != got.end() ? 1 : 0;
  }
  EXPECT_EQ(12U, found);
}

TEST_P(HnswIndexTest, OpenReadsTheHeaderFromTheSegmentMeta) {
  constexpr size_t kRows = 200;
  const auto vecs = MakeVectors(kRows, 17);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto reader = BuildIndex(dir, vecs, Metric(), Quant(), NbBits());
  const auto& segment = (reader)[0];
  const auto& built = segment.Hnsw(kVec)->Header();

  const auto name =
    irs::FileName(irs::FileName(segment.Id()), irs::kIdxFormatExt);
  ASSERT_EQ(1U, reader.size());
  const auto size = segment.Base().Files().Size(irs::kIdxFile);
  auto bytes = dir.ReadWhole(name);
  ASSERT_EQ(size, bytes.size());
  absl::c_fill(bytes, irs::byte_type{0});
  tests::IndexDir zeroed{TestEnv::MemoryRoot()};
  {
    auto out = zeroed.Create(name);
    out->WriteData(bytes.data(), bytes.size());
    out->Close();
  }
  irs::SegmentFiles files{.id = segment.Id()};
  files.Add(irs::kIdxFile, segment.Id(), size, {});
  auto meta = irs::ReadSegment(dir.Fs(), dir.Root(), segment.Base().Files());
  const irs::SegmentReader idx{zeroed.Fs(),
                               zeroed.Root(),
                               files,
                               {
                                 .terms = std::move(meta.terms),
                                 .norms = std::move(meta.norms),
                                 .hnsw = std::move(meta.hnsw),
                                 .ivf = std::move(meta.ivf),
                               },
                               zeroed.Directory()->Hnsw()};
  const auto& header = idx.Hnsw(kVec)->Header();
  EXPECT_EQ(kDim, header.d);
  EXPECT_EQ(Metric(), header.metric);
  EXPECT_EQ(Quant(), header.quant);
  EXPECT_EQ(kRows, header.rows);
  EXPECT_EQ(built.record_size, header.record_size);
  EXPECT_EQ(built.rotated, header.rotated);
}

constexpr std::string_view kRawGraph = "irs::HnswRawGraph";
constexpr std::string_view kFrameByFrame = "irs::HnswGraphReadsFrameByFrame";

void ThreadsFor(size_t count, absl::FunctionRef<void(size_t)> body) {
  std::vector<std::thread> threads;
  threads.reserve(count);
  for (size_t i = 0; i != count; ++i) {
    threads.emplace_back([body, i] { body(i); });
  }
  for (auto& thread : threads) {
    thread.join();
  }
}

struct WideGraph {
  tests::Reader reader;
  uint64_t idx_bytes = 0;
};

irs::Workers TestWorkers() {
  return {
    .scheduler = irs::Runtime::Get().Scheduler(),
    .width = 4,
  };
}

WideGraph BuildWideGraph(const tests::IndexDir& dir,
                         const std::vector<irs::TrackedVector<float>>& vecs,
                         const irs::Workers& workers) {
  tests::IndexOptions opts;
  SetAnn(opts, irs::AnnInfo{
                 .kind = irs::AnnKind::Hnsw,
                 .index_id = kVec,
                 .column_id = kVec,
                 .d = static_cast<int>(kDim),
                 .metric = irs::VectorMetric::L2Sqr,
                 .quant = {.kind = irs::VectorQuantization::None},
                 .m = 2048,
                 .ef_construction = 2048,
               });
  opts.workers = &workers;
  auto writer = dir.Session(opts);
  {
    auto& trx = writer;
    for (const auto& vec : vecs) {
      auto doc = trx.Insert();
      WriteVectorAt(*doc.Columns(), doc.DocId(), vec);
    }
  }
  dir.Commit(writer);
  WideGraph built{.reader = dir.Read()};
  built.idx_bytes = dir
                      .Open(irs::FileName(irs::FileName(built.reader[0].Id()),
                                          irs::kIdxFormatExt),
                            duckdb::MappedFileAccess::NORMAL)
                      ->GetSize();
  return built;
}

TEST(HnswGraphFormatTest, PackedGraphLoadsAsTheRawGraph) {
  if (!duckdb::FaultPoints::Arm(kRawGraph)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  const auto workers = TestWorkers();
  const auto vecs = MakeVectors(2000, 29);
  const tests::IndexDir raw_dir{TestEnv::MemoryRoot()};
  const auto raw = BuildWideGraph(raw_dir, vecs, workers);
  duckdb::FaultPoints::Disarm(kRawGraph);
  const tests::IndexDir packed_dir{TestEnv::MemoryRoot()};
  const auto packed = BuildWideGraph(packed_dir, vecs, workers);
  EXPECT_LT(packed.idx_bytes * 4, raw.idx_bytes);

  const auto load = [](const tests::Reader& reader) {
    return &reader[0].Hnsw(kVec)->Load(ThreadsFor);
  };
  const auto from_raw = load(raw.reader);
  ASSERT_GT(raw.idx_bytes, 2 * irs::compression::kFrameBytes);
  ASSERT_TRUE(duckdb::FaultPoints::Arm(kFrameByFrame));
  const auto from_packed = load(packed.reader);
  duckdb::FaultPoints::Disarm(kFrameByFrame);
  ASSERT_TRUE(from_raw && from_packed);
  const auto& expected = from_raw->graph;
  const auto& actual = from_packed->graph;
  ASSERT_EQ(expected.Size(), vecs.size());
  ASSERT_EQ(actual.Size(), expected.Size());
  EXPECT_EQ(actual.M(), expected.M());
  EXPECT_EQ(actual.EntryPoint(), expected.EntryPoint());
  ASSERT_TRUE(absl::c_equal(actual.Levels(), expected.Levels()));
  for (uint32_t node = 0; node != expected.Size(); ++node) {
    for (uint32_t level = 0; level != expected.LevelOf(node); ++level) {
      ASSERT_TRUE(absl::c_equal(actual.Neighbors(node, level),
                                expected.Neighbors(node, level)))
        << "node " << node << " level " << level;
    }
  }
}

TEST(HnswGraphFormatTest, PackedLinkArraysMustMatchTheLevels) {
  constexpr uint32_t kM = 2;
  constexpr std::array<irs::byte_type, 4> kLevels{1, 1, 1, 1};
  constexpr uint64_t kBaseBytes = kLevels.size() * 2 * kM * sizeof(uint32_t);
  irs::bstring bytes;
  for (const uint32_t value : {kM, uint32_t{0}, uint32_t{1}}) {
    bytes.append(reinterpret_cast<const irs::byte_type*>(&value),
                 sizeof(value));
  }
  bytes.append(kLevels.data(), kLevels.size());
  const auto frames_of = [](uint64_t raw_bytes) {
    irs::compression::Frames frames{.codec = irs::compression::Codec::Lz4,
                                    .raw_bytes = raw_bytes};
    if (raw_bytes != 0) {
      frames.sizes.push_back(static_cast<uint32_t>(raw_bytes));
    }
    return frames;
  };
  for (const auto& [base, upper] :
       {std::pair{kBaseBytes + sizeof(uint32_t), uint64_t{0}},
        std::pair{kBaseBytes, uint64_t{sizeof(uint32_t)}}}) {
    const irs::HnswGraphFrames frames{
      .levels = frames_of(kLevels.size()),
      .base = frames_of(base),
      .upper = frames_of(upper),
    };
    duckdb::InputFileReader in{
      std::span<const duckdb::data_t>{bytes.data(), bytes.size()}};
    ASSERT_SQL_ERROR(irs::HnswGraph::DeserializePacked(in, frames, irs::Serial),
                     ERRCODE_DATA_CORRUPTED);
  }
}

TEST(HnswGraphFormatTest, AGraphWithoutLevelsIsCorrupted) {
  constexpr std::string_view kSegment = "corrupted";
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  dir.Seal(kSegment, [](duckdb::BinarySerializer& out) {
    out.WriteList(
      irs::kSegHnsw, "hnsw", 1,
      [](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
        list.WriteObject([](duckdb::BinarySerializer& obj) {
          obj.WriteProperty<uint64_t>(0, "id", kVec);
          obj.WriteProperty<uint64_t>(1, "offset", 0);
          obj.WriteProperty<uint64_t>(2, "size", 0);
          obj.WriteProperty<uint32_t>(3, "d", kDim);
          obj.WriteProperty<uint8_t>(
            4, "metric", static_cast<uint8_t>(irs::VectorMetric::L2Sqr));
          obj.WriteProperty<uint8_t>(
            5, "quant", static_cast<uint8_t>(irs::VectorQuantization::None));
          obj.WriteProperty<uint32_t>(6, "record_size", 0);
          obj.WriteProperty<uint64_t>(7, "rows", 1);
          obj.WriteProperty<bool>(8, "rotated", false);
          obj.WriteObject(9, "graph", [](duckdb::BinarySerializer& graph) {
            for (const auto& [field, tag] :
                 {std::pair{irs::kHnswGraphLevels, "levels"},
                  std::pair{irs::kHnswGraphBase, "base"},
                  std::pair{irs::kHnswGraphUpper, "upper"}}) {
              graph.WriteObject(field, tag,
                                [](duckdb::BinarySerializer& frames) {
                                  irs::compression::WriteFrames(
                                    frames, irs::compression::Frames{});
                                });
            }
          });
        });
      });
  });
  ASSERT_SQL_ERROR(dir.OpenIndex(kSegment), ERRCODE_DATA_CORRUPTED);
}

std::string Refusal(absl::FunctionRef<void()> open, int code) {
  try {
    open();
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(code, e.Code()) << e.what();
    return e.what();
  }
  ADD_FAILURE() << "expected irs::SqlException";
  return {};
}

std::string OpenRefusal(uint64_t size, uint8_t metric, uint8_t quant,
                        int code) {
  constexpr std::string_view kSegment = "refused";
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  dir.Seal(kSegment, [&](duckdb::BinarySerializer& out) {
    out.WriteList(irs::kSegHnsw, "hnsw", 1,
                  [&](duckdb::BinarySerializer::List& list, duckdb::idx_t) {
                    list.WriteObject([&](duckdb::BinarySerializer& obj) {
                      obj.WriteProperty<uint64_t>(0, "id", kVec);
                      obj.WriteProperty<uint64_t>(1, "offset", 0);
                      obj.WriteProperty<uint64_t>(2, "size", size);
                      obj.WriteProperty<uint32_t>(3, "d", kDim);
                      obj.WriteProperty<uint8_t>(4, "metric", metric);
                      obj.WriteProperty<uint8_t>(5, "quant", quant);
                      obj.WriteProperty<uint32_t>(6, "record_size", 0);
                      obj.WriteProperty<uint64_t>(7, "rows", 1);
                      obj.WriteProperty<bool>(8, "rotated", false);
                    });
                  });
  });
  return Refusal([&] { dir.OpenIndex(kSegment); }, code);
}

TEST(HnswGraphFormatTest, AnIndexOutsideTheIndexFileIsCorrupted) {
  constexpr auto kL2 = static_cast<uint8_t>(irs::VectorMetric::L2Sqr);
  constexpr auto kNone = static_cast<uint8_t>(irs::VectorQuantization::None);
  const auto past_end = OpenRefusal(16, kL2, kNone, ERRCODE_INDEX_CORRUPTED);
  EXPECT_NE(std::string::npos,
            past_end.find("HNSW index of field 1 out of range (offset 0, "
                          "size 16)"))
    << past_end;
  const auto missing = OpenRefusal(0, kL2, kNone, ERRCODE_INDEX_CORRUPTED);
  EXPECT_NE(std::string::npos, missing.find("refers to a missing `.idx` file"))
    << missing;
}

TEST(HnswGraphFormatTest, AnUnknownMetricOrQuantizationIsRefused) {
  constexpr auto kL2 = static_cast<uint8_t>(irs::VectorMetric::L2Sqr);
  constexpr auto kNone = static_cast<uint8_t>(irs::VectorQuantization::None);
  const auto metric = OpenRefusal(0, 200, kNone, ERRCODE_FEATURE_NOT_SUPPORTED);
  EXPECT_NE(std::string::npos,
            metric.find("HNSW index of field 1 has metric 200, which this "
                        "release of SereneDB does not have"))
    << metric;
  const auto quant = OpenRefusal(0, kL2, 200, ERRCODE_FEATURE_NOT_SUPPORTED);
  EXPECT_NE(std::string::npos,
            quant.find("HNSW index of field 1 has quant 200, which this "
                       "release of SereneDB does not have"))
    << quant;
}

TEST(HnswGraphFormatTest, AnIndexThatEndsBeforeItsDataIsCorrupted) {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto reader =
    BuildIndex(dir, MakeVectors(200, 17), irs::VectorMetric::L2Sqr,
               irs::VectorQuantization::None);
  ASSERT_EQ(1U, reader.size());
  const auto& segment = reader[0].Base();
  auto meta = irs::ReadSegment(dir.Fs(), dir.Root(), segment.Files());
  ASSERT_EQ(1U, meta.hnsw.size());
  --meta.hnsw.front().meta.size;
  const irs::SegmentReader shorter{dir.Fs(),
                                   dir.Root(),
                                   segment.Files(),
                                   {
                                     .terms = std::move(meta.terms),
                                     .norms = std::move(meta.norms),
                                     .hnsw = std::move(meta.hnsw),
                                     .ivf = std::move(meta.ivf),
                                   },
                                   dir.Directory()->Hnsw()};
  const auto message = Refusal([&] { shorter.Hnsw(kVec)->Load(irs::Serial); },
                               ERRCODE_INDEX_CORRUPTED);
  EXPECT_NE(std::string::npos, message.find("HNSW index of field 1 ends at"))
    << message;
}

INSTANTIATE_TEST_SUITE_P(
  metrics, HnswIndexTest,
  ::testing::Combine(
    ::testing::Values(irs::VectorMetric::L2Sqr, irs::VectorMetric::InnerProduct,
                      irs::VectorMetric::Cosine, irs::VectorMetric::L1),
    ::testing::Values(HnswQuant{irs::VectorQuantization::None, 0, 0.9},
                      HnswQuant{irs::VectorQuantization::SQ8, 0, 0.9},
                      HnswQuant{irs::VectorQuantization::SQ4, 0, 0.7},
                      HnswQuant{irs::VectorQuantization::TQ, 4, 0.7},
                      HnswQuant{irs::VectorQuantization::TQ, 2, 0.5},
                      HnswQuant{irs::VectorQuantization::TQ, 3, 0.5},
                      HnswQuant{irs::VectorQuantization::BQ, 1, 0.3},
                      HnswQuant{irs::VectorQuantization::BQ, 2, 0.5},
                      HnswQuant{irs::VectorQuantization::OSQ, 1, 0.5},
                      HnswQuant{irs::VectorQuantization::OSQ, 4, 0.8},
                      HnswQuant{irs::VectorQuantization::FP16, 0, 0.9},
                      HnswQuant{irs::VectorQuantization::BF16, 0, 0.9})));

}  // namespace
namespace {

struct SelectRefDist {
  const irs::TrackedVector<float>* pts;
  uint32_t d;
  // Selects which HnswSelectNeighbors form runs; both must agree with the
  // reference, since a quantizer without a symmetric estimator still takes the
  // accepted-side path in production.
  bool cheap_pair = true;

  bool CheapPair() const noexcept { return cheap_pair; }

  irs::score_t Pair(uint32_t a, uint32_t b) const noexcept {
    const float* x = pts->data() + static_cast<size_t>(a) * d;
    const float* y = pts->data() + static_cast<size_t>(b) * d;
    float s = 0.f;
    for (uint32_t i = 0; i < d; ++i) {
      const float t = x[i] - y[i];
      s += t * t;
    }
    return -s;
  }

  void PairBatch(uint32_t from, std::span<const uint32_t> to,
                 irs::score_t* out) const noexcept {
    for (size_t i = 0; i < to.size(); ++i) {
      out[i] = Pair(from, to[i]);
    }
  }
};

// The shape HnswSelectNeighbors had before it was scored from the accepted
// side; kept here so the transposed version is pinned against it.
irs::TrackedVector<uint32_t> SelectReference(
  const SelectRefDist& dist, std::span<const irs::HnswCandidate> in,
  uint32_t limit) {
  irs::TrackedVector<uint32_t> out;
  for (const auto& cand : in) {
    if (out.size() >= limit) {
      break;
    }
    bool keep = true;
    for (const uint32_t a : out) {
      if (dist.Pair(cand.node, a) > cand.score) {
        keep = false;
        break;
      }
    }
    if (keep) {
      out.push_back(cand.node);
    }
  }
  return out;
}

}  // namespace

template<irs::VectorMetric M>
void CheckPanoramaDist(const irs::TrackedVector<float>& base,
                       const irs::TrackedVector<float>& norms,
                       const irs::TrackedVector<float>& query, uint32_t d) {
  const size_t rows = norms.size();
  irs::TrackedVector<float> tails(irs::HnswPanoramaLevels(d) + 1);
  irs::HnswPanoramaTails(query.data(), d, tails.data());
  const irs::HnswPanoramaDist<M> dist{.base = base.data(),
                                      .d = d,
                                      .q = query.data(),
                                      .tails = tails.data(),
                                      .norms = norms.data()};
  irs::TrackedVector<uint32_t> ids(rows);
  std::iota(ids.begin(), ids.end(), 0U);
  std::vector<irs::score_t> exact(rows);
  irs::HnswComputeDistances<M>(query.data(), base.data(), d, ids, exact.data());
  std::vector<irs::score_t> scored(rows);
  dist.Batch(ids, scored.data());
  for (size_t i = 0; i < rows; ++i) {
    ASSERT_EQ(scored[i], exact[i]) << "d=" << d << " row " << i;
  }
  auto sorted = exact;
  std::ranges::sort(sorted);
  for (const double share : {0.1, 0.5, 0.9}) {
    const auto threshold =
      sorted[static_cast<size_t>(share * static_cast<double>(rows - 1))];
    dist.Batch(ids, scored.data(), threshold);
    size_t dropped = 0;
    for (size_t i = 0; i < rows; ++i) {
      if (scored[i] == irs::kHnswNoThreshold) {
        ++dropped;
        EXPECT_LE(exact[i], threshold)
          << "d=" << d << " share " << share << " row " << i;
      } else {
        EXPECT_NEAR(scored[i], exact[i], 1e-4f * (1.f + std::abs(exact[i])))
          << "d=" << d << " share " << share << " row " << i;
      }
    }
    if (d > irs::kHnswPanoramaLevel && share > 0.5) {
      EXPECT_GT(dropped, 0U) << "d=" << d << " share " << share;
    }
  }
}

TEST(HnswPanoramaDistTest, PrunesOnlyRowsThatCannotBeatTheThreshold) {
  for (const uint32_t d : {64U, 96U, 130U}) {
    constexpr size_t kRows = 400;
    absl::random_internal::pcg32_oneseq_engine rng{d};
    const auto draw = [&](uint32_t j) {
      return absl::Uniform<float>(rng, -1.f, 1.f) /
             (1.f + static_cast<float>(j) / 8.f);
    };
    irs::TrackedVector<float> base(kRows * d);
    irs::TrackedVector<float> norms(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      for (uint32_t j = 0; j < d; ++j) {
        base[i * d + j] = draw(j);
      }
      norms[i] = irs::NormL2Sqr(base.data() + i * d, d);
    }
    for (size_t qi = 0; qi < 8; ++qi) {
      irs::TrackedVector<float> query(d);
      for (uint32_t j = 0; j < d; ++j) {
        query[j] = draw(j);
      }
      CheckPanoramaDist<irs::VectorMetric::L2Sqr>(base, norms, query, d);
      CheckPanoramaDist<irs::VectorMetric::InnerProduct>(base, norms, query, d);
    }
  }
}

namespace {

std::vector<irs::TrackedVector<float>> MakeDecayingVectors(size_t n,
                                                           uint32_t seed,
                                                           uint32_t d) {
  auto out = MakeVectors(n, seed, d);
  for (auto& v : out) {
    for (uint32_t j = 0; j < d; ++j) {
      v[j] /= 1.f + static_cast<float>(j) / 8.f;
    }
  }
  return out;
}

std::vector<std::shared_ptr<const irs::TrackedVector<float>>> SegmentBases(
  const tests::Reader& reader) {
  std::vector<std::shared_ptr<const irs::TrackedVector<float>>> out;
  for (const auto& segment : reader) {
    out.push_back(segment.Hnsw(kVec)->Load(irs::Serial).rotation);
  }
  return out;
}

void AppendBatch(const tests::IndexDir& dir, irs::SegmentSession& writer,
                 std::span<const irs::TrackedVector<float>> vecs) {
  for (const auto& vec : vecs) {
    auto doc = writer.Insert();
    WriteVectorAt(*doc.Columns(), doc.DocId(), vec);
  }
  dir.Commit(writer);
}

template<irs::VectorMetric M>
double PlainScore(std::span<const float> query, std::span<const float> row) {
  double sum = 0;
  for (size_t j = 0; j < query.size(); ++j) {
    const double diff = double{query[j]} - row[j];
    sum +=
      M == irs::VectorMetric::L2Sqr ? -diff * diff : double{query[j]} * row[j];
  }
  return sum;
}

template<irs::VectorMetric M>
void CheckEveryBatchSize(uint32_t d) {
  constexpr size_t kRows = 200;
  constexpr irs::score_t kFar = 1000.f;
  const auto vectors = MakeDecayingVectors(kRows + 1, d, d);
  const auto& query = vectors.back();
  std::vector<float> base;
  std::vector<float> norms(kRows);
  for (size_t row = 0; row < kRows; ++row) {
    base.insert(base.end(), vectors[row].begin(), vectors[row].end());
    norms[row] = irs::NormL2Sqr(vectors[row].data(), d);
  }
  std::vector<float> tails(irs::HnswPanoramaLevels(d) + 1);
  irs::HnswPanoramaTails(query.data(), d, tails.data());
  const irs::HnswPanoramaDist<M> dist{.base = base.data(),
                                      .d = d,
                                      .q = query.data(),
                                      .tails = tails.data(),
                                      .norms = norms.data()};
  std::vector<uint32_t> ids(kRows);
  std::vector<double> want(kRows);
  std::vector<irs::score_t> alone(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    ids[i] = static_cast<uint32_t>(i * 37 % kRows);
    want[i] = PlainScore<M>(query, vectors[ids[i]]);
    dist.Batch({&ids[i], 1}, &alone[i], -kFar);
  }
  std::vector<irs::score_t> got(kRows);
  for (size_t n = 1; n <= kRows; ++n) {
    std::vector<irs::score_t> sorted(alone.begin(), alone.begin() + n);
    absl::c_sort(sorted);
    for (const auto threshold : {-kFar, sorted[n / 2], kFar}) {
      dist.Batch(std::span{ids}.first(n), got.data(), threshold);
      size_t dropped = 0;
      for (size_t i = 0; i < n; ++i) {
        const double tolerance = 1e-4 * (1 + std::abs(want[i]));
        if (got[i] == irs::kHnswNoThreshold) {
          ++dropped;
          ASSERT_LE(want[i], threshold + tolerance)
            << "d=" << d << " n=" << n << " row " << i;
        } else {
          ASSERT_EQ(got[i], alone[i])
            << "d=" << d << " n=" << n << " row " << i;
          ASSERT_NEAR(got[i], want[i], tolerance)
            << "d=" << d << " n=" << n << " row " << i;
        }
      }
      if (threshold == -kFar) {
        ASSERT_EQ(dropped, 0U) << "d=" << d << " n=" << n;
      } else if (threshold == kFar) {
        ASSERT_EQ(dropped, d > irs::kHnswPanoramaLevel ? n : 0U)
          << "d=" << d << " n=" << n;
      }
    }
  }
}

}  // namespace

TEST(HnswPanoramaDistTest, ScoresEveryBatchLikeAPlainScan) {
  const auto detected = irs::gCpuFeatures;
  const absl::Cleanup restore = [&] { irs::gCpuFeatures = detected; };
  for (const auto& features : {detected, irs::CpuFeatures{}}) {
    irs::gCpuFeatures = features;
    SCOPED_TRACE(irs::vector_kernels::HasWide() ? "wide" : "base");
    for (const uint32_t d : {63U, 64U, 65U, 128U, 129U, 768U}) {
      CheckEveryBatchSize<irs::VectorMetric::L2Sqr>(d);
      CheckEveryBatchSize<irs::VectorMetric::InnerProduct>(d);
    }
  }
}

TEST(AnnQueryCacheTest, ThreadsShareOneRotationPerBasis) {
  constexpr uint32_t kD = 4 * irs::kHnswPanoramaLevel + 17;
  absl::random_internal::pcg32_oneseq_engine rng{kD};
  const auto random = [&](size_t n) {
    irs::TrackedVector<float> out(n);
    for (auto& v : out) {
      v = absl::Uniform<float>(rng, -1.f, 1.f);
    }
    return out;
  };
  const auto first =
    std::make_shared<const irs::TrackedVector<float>>(random(size_t{kD} * kD));
  const auto second =
    std::make_shared<const irs::TrackedVector<float>>(random(size_t{kD} * kD));
  const auto query = random(kD);

  irs::AnnQueryCache cache;
  constexpr size_t kThreads = 8;
  std::vector<std::shared_ptr<const irs::PanoramaQuery>> got(2 * kThreads);
  std::vector<std::thread> threads;
  for (size_t t = 0; t < 2 * kThreads; ++t) {
    threads.emplace_back([&, t] {
      got[t] = cache.Get(t % 2 == 0 ? first : second, nullptr, query);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  for (const auto* basis : {first.get(), second.get()}) {
    const size_t parity = basis == first.get() ? 0 : 1;
    irs::TrackedVector<float> rotated(kD);
    for (uint32_t row = 0; row < kD; ++row) {
      double sum = 0;
      for (uint32_t col = 0; col < kD; ++col) {
        sum += double{(*basis)[size_t{row} * kD + col]} * query[col];
      }
      rotated[row] = static_cast<float>(sum);
    }
    irs::TrackedVector<float> tails(irs::HnswPanoramaLevels(kD) + 1);
    irs::HnswPanoramaTails(rotated.data(), kD, tails.data());
    const auto& shared = got[parity];
    for (size_t t = parity; t < got.size(); t += 2) {
      ASSERT_EQ(shared, got[t]);
    }
    for (uint32_t i = 0; i < kD; ++i) {
      ASSERT_NEAR(rotated[i], shared->rotated[i],
                  1e-4f * (1.f + std::abs(rotated[i])))
        << "row " << i;
    }
    for (size_t i = 0; i < tails.size(); ++i) {
      ASSERT_NEAR(tails[i], shared->tails[i], 1e-3f * (1.f + tails[i]))
        << "level " << i;
    }
  }
  EXPECT_NE(got[0], got[1]);

  auto copy = cache;
  EXPECT_NE(got[0], copy.Get(first, nullptr, query));
}

TEST(AnnQueryCacheTest, ByteBasisRotatesWithinItsPrecision) {
  constexpr uint32_t kD = 4 * irs::kHnswPanoramaLevel + 17;
  absl::random_internal::pcg32_oneseq_engine rng{kD + 1};
  const auto random = [&](size_t n) {
    irs::TrackedVector<float> out(n);
    for (auto& v : out) {
      v = absl::Uniform<float>(rng, -1.f, 1.f);
    }
    return out;
  };
  const auto basis =
    std::make_shared<const irs::TrackedVector<float>>(random(size_t{kD} * kD));
  const auto query = random(kD);
  irs::HnswBases bases;
  const auto bytes = bases.Bytes(basis);
  ASSERT_EQ(bytes->codes.size(), basis->size());
  ASSERT_EQ(bytes->scales.size(), kD);
  EXPECT_EQ(bytes, bases.Bytes(basis));
  irs::AnnQueryCache cache;
  const auto got = cache.Get(basis, bytes, query);
  double mass = 0;
  for (const auto v : query) {
    mass += std::abs(double{v});
  }
  for (uint32_t row = 0; row < kD; ++row) {
    double sum = 0;
    double peak = 0;
    for (uint32_t col = 0; col < kD; ++col) {
      const double b = (*basis)[size_t{row} * kD + col];
      sum += b * query[col];
      peak = std::max(peak, std::abs(b));
    }
    ASSERT_NEAR(bytes->scales[row], peak / 127, 1e-6 * peak) << "row " << row;
    ASSERT_NEAR(got->rotated[row], sum, 0.55 * bytes->scales[row] * mass)
      << "row " << row;
  }
}

TEST(AnnQueryCacheTest, ByteBasisRotatesANonFiniteQueryAsTheFloatBasis) {
  constexpr uint32_t kD = 4 * irs::kHnswPanoramaLevel;
  absl::random_internal::pcg32_oneseq_engine rng{kD};
  irs::TrackedVector<float> values(size_t{kD} * kD);
  for (auto& v : values) {
    v = absl::Uniform<float>(rng, -1.f, 1.f);
  }
  const auto basis =
    std::make_shared<const irs::TrackedVector<float>>(std::move(values));
  irs::HnswBases bases;
  for (const float bad : {std::numeric_limits<float>::quiet_NaN(),
                          std::numeric_limits<float>::infinity()}) {
    irs::TrackedVector<float> query(kD, 0.5f);
    query[7] = bad;
    irs::AnnQueryCache narrow;
    irs::AnnQueryCache wide;
    const auto got = narrow.Get(basis, bases.Bytes(basis), query);
    const auto want = wide.Get(basis, nullptr, query);
    for (uint32_t row = 0; row < kD; ++row) {
      if (std::isnan(want->rotated[row])) {
        ASSERT_TRUE(std::isnan(got->rotated[row])) << "row " << row;
      } else {
        ASSERT_EQ(got->rotated[row], want->rotated[row]) << "row " << row;
      }
    }
  }
}

TEST(AnnQueryCacheTest, ByteBasisRotatesAnAlignedQueryAtTheWidestBasis) {
  constexpr uint32_t kD = irs::kHnswPanoramaMaxDim;
  const auto basis =
    std::make_shared<const irs::TrackedVector<float>>(size_t{kD} * kD, -1.f);
  const irs::TrackedVector<float> query(kD, 1.f);
  irs::HnswBases bases;
  irs::AnnQueryCache cache;
  const auto got = cache.Get(basis, bases.Bytes(basis), query);
  for (uint32_t row = 0; row < kD; ++row) {
    ASSERT_NEAR(got->rotated[row], -float{kD}, 1e-3f * kD) << "row " << row;
  }
}

TEST(HnswPanoramaBasisTest, SegmentsOfAnIndexShareOneBasis) {
  constexpr uint32_t kD = irs::kHnswPanoramaMinDim;
  constexpr size_t kBatch = 8 * kD;
  constexpr size_t kK = 10;
  for (const auto metric :
       {irs::VectorMetric::L2Sqr, irs::VectorMetric::InnerProduct}) {
    const auto vecs = MakeDecayingVectors(3 * kBatch, 41, kD);
    const std::span all{vecs};
    const std::vector indexed(vecs.begin(), vecs.begin() + 2 * kBatch);
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    {
      const auto options =
        MakeWriterOptions(metric, irs::VectorQuantization::None, 0, kD);
      auto writer = dir.Session(options);
      AppendBatch(dir, writer, all.subspan(0, kBatch));
      AppendBatch(dir, writer, all.subspan(kBatch, kBatch));
      const auto flushed = SegmentBases(dir.Read());
      ASSERT_EQ(2U, flushed.size());
      ASSERT_NE(nullptr, flushed[0]);
      ASSERT_EQ(size_t{kD} * kD, flushed[0]->size());
      EXPECT_EQ(flushed[0], flushed[1]);

      dir.Merge(
        irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
        options);
      const auto merged = dir.Read();
      ASSERT_EQ(1U, merged.size());
      EXPECT_EQ(flushed[0], SegmentBases(merged)[0]);

      size_t total = 0;
      size_t hits = 0;
      for (const auto& q : MakeDecayingVectors(20, 43, kD)) {
        auto filter =
          MakeKnnFilter(q, metric, irs::VectorQuantization::None, 128);
        const auto got = RunKnn(merged, filter);
        for (const auto doc : BruteForceTopK(indexed, q, metric, kK)) {
          ++total;
          hits += std::ranges::find(got, doc) != got.end() ? 1 : 0;
        }
      }
      EXPECT_GE(static_cast<double>(hits) / static_cast<double>(total), 0.95)
        << "metric " << static_cast<int>(metric);
    }
    const auto reopened = dir.Reopen();
    auto writer = reopened.Session(
      MakeWriterOptions(metric, irs::VectorQuantization::None, 0, kD));
    const auto loaded = SegmentBases(reopened.Read());
    ASSERT_EQ(1U, loaded.size());
    ASSERT_NE(nullptr, loaded[0]);
    AppendBatch(reopened, writer, all.subspan(2 * kBatch, kBatch));
    const auto appended = SegmentBases(reopened.Read());

    ASSERT_EQ(2U, appended.size());
    EXPECT_EQ(loaded[0], appended[0]);
    EXPECT_EQ(loaded[0], appended[1]);
  }
}

TEST(HnswPanoramaBasisTest, AMergeOfUnrotatedSegmentsTrainsABasis) {
  constexpr uint32_t kD = irs::kHnswPanoramaMinDim;
  constexpr size_t kBatch = 4 * kD + 1;
  const auto vecs = MakeDecayingVectors(2 * kBatch, 59, kD);
  const std::span all{vecs};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto options = MakeWriterOptions(irs::VectorMetric::L2Sqr,
                                         irs::VectorQuantization::None, 0, kD);
  auto writer = dir.Session(options);
  AppendBatch(dir, writer, all.subspan(0, kBatch));
  AppendBatch(dir, writer, all.subspan(kBatch, kBatch));
  const auto flushed = SegmentBases(dir.Read());
  ASSERT_EQ(2U, flushed.size());
  EXPECT_EQ(nullptr, flushed[0]);
  EXPECT_EQ(nullptr, flushed[1]);

  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
            options);
  const auto merged = SegmentBases(dir.Read());
  ASSERT_EQ(1U, merged.size());
  ASSERT_NE(nullptr, merged[0]);
  EXPECT_EQ(size_t{kD} * kD, merged[0]->size());
}

TEST(HnswPanoramaBasisTest, Sq8CodesRotateIntoTheSharedBasis) {
  constexpr uint32_t kD = irs::kHnswPanoramaMinDim + 40;
  constexpr size_t kBatch = 8 * kD;
  constexpr size_t kK = 10;
  constexpr auto kMetric = irs::VectorMetric::InnerProduct;
  constexpr auto kQuant = irs::VectorQuantization::SQ8;
  const auto vecs = MakeDecayingVectors(2 * kBatch, 47, kD);
  const std::span all{vecs};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  const auto options = MakeWriterOptions(kMetric, kQuant, 0, kD);
  auto writer = dir.Session(options);
  AppendBatch(dir, writer, all.subspan(0, kBatch));
  AppendBatch(dir, writer, all.subspan(kBatch, kBatch));
  const auto flushed = SegmentBases(dir.Read());
  ASSERT_EQ(2U, flushed.size());
  ASSERT_NE(nullptr, flushed[0]);
  EXPECT_EQ(flushed[0], flushed[1]);
  for (const auto& segment : dir.Read()) {
    EXPECT_EQ(segment.Hnsw(kVec)->Load(irs::Serial).tails.size(),
              size_t{kBatch} * irs::HnswCodeTails(kD));
  }

  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
            options);
  const auto merged = dir.Read();
  ASSERT_EQ(1U, merged.size());
  EXPECT_EQ(flushed[0], SegmentBases(merged)[0]);

  size_t total = 0;
  size_t hits = 0;
  for (const auto& q : MakeDecayingVectors(20, 53, kD)) {
    auto filter = MakeKnnFilter(q, kMetric, kQuant, 128);
    const auto got = RunKnn(merged, filter);
    for (const auto doc : BruteForceTopK(vecs, q, kMetric, kK)) {
      ++total;
      hits += std::ranges::find(got, doc) != got.end() ? 1 : 0;
    }
  }
  EXPECT_GE(static_cast<double>(hits) / static_cast<double>(total), 0.95);
}

TEST(HnswPanoramaBasisTest, AnExactScanRotatesItsQueryIntoTheBasis) {
  constexpr uint32_t kD = irs::kHnswPanoramaMinDim + 40;
  constexpr size_t kBatch = 8 * kD;
  constexpr auto kMetric = irs::VectorMetric::InnerProduct;
  const auto vecs = MakeDecayingVectors(kBatch, 61, kD);
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session(
    MakeWriterOptions(kMetric, irs::VectorQuantization::SQ8, 0, kD));
  AppendBatch(dir, writer, vecs);
  const auto reader = dir.Read();
  ASSERT_EQ(1U, reader.size());
  const auto& index = *reader[0].Hnsw(kVec);
  ASSERT_TRUE(index.Header().rotated);
  const auto codes = index.PrepareExact({}, vecs[0], kMetric);
  ASSERT_NE(nullptr, codes.bound);
  EXPECT_EQ(index.Load(irs::Serial).codes.data(), codes.codes);
  EXPECT_EQ(index.Header().record_size, codes.record_size);
}

TEST(HnswMergeTest, ADonorGraphBuiltWithAnotherMIsNotReused) {
  const auto vecs = MakeVectors(600, 13);
  const std::span all{vecs};
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session(
    MakeWriterOptions(irs::VectorMetric::L2Sqr, irs::VectorQuantization::None));
  AppendBatch(dir, writer, all.subspan(0, 500));
  AppendBatch(dir, writer, all.subspan(500));
  ASSERT_EQ(2U, dir.Read().size());
  ASSERT_EQ(8U, dir.Read()[0].Hnsw(kVec)->Load(irs::Serial).graph.M());

  tests::IndexOptions wider;
  SetAnn(wider, irs::AnnInfo{
                  .kind = irs::AnnKind::Hnsw,
                  .index_id = kVec,
                  .column_id = kVec,
                  .d = static_cast<int>(kDim),
                  .metric = irs::VectorMetric::L2Sqr,
                  .quant = {.kind = irs::VectorQuantization::None},
                  .m = 16,
                  .ef_construction = 64,
                });
  dir.Merge(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()),
            wider);
  const auto merged = dir.Read();
  ASSERT_EQ(1U, merged.size());
  EXPECT_EQ(16U, merged[0].Hnsw(kVec)->Load(irs::Serial).graph.M());
}

// The share of nodes carrying a row above level 0 is what the greedy descent
// navigates on, and it follows directly from how the level sample is rounded:
// truncating (hnswlib) admits at sample >= 1 -> 1/m, rounding (qdrant, and us)
// admits at sample >= 0.5 -> 1/sqrt(m). At m=16 that is 25% against 6.25%.
// Pinned because the two differ by a single cast and the search-side cost of
// getting it wrong -- 2x the ef_search for the same recall -- shows up nowhere
// near this code.
TEST(HnswRandomLevelTest, UpperLevelShareMatchesRoundedDraw) {
  for (const uint32_t m : {8U, 16U, 32U}) {
    constexpr size_t kDraws = 200000;
    absl::random_internal::pcg32_oneseq_engine rng{irs::kHnswBuildSeed};
    size_t above = 0;
    double levels = 0;
    for (size_t i = 0; i < kDraws; ++i) {
      const auto count = irs::HnswRandomLevel(rng, m);
      ASSERT_GE(count, 1U);
      above += count > 1 ? 1 : 0;
      levels += static_cast<double>(count);
    }
    const double share = static_cast<double>(above) / kDraws;
    const double want = 1.0 / std::sqrt(static_cast<double>(m));
    EXPECT_NEAR(share, want, 0.01)
      << "m=" << m << " share above level 0 " << share << " want ~" << want
      << " (truncation would give " << 1.0 / m << ")";
    // Expected rows per node feeds graph memory and insert cost.
    const double want_levels =
      1.0 + std::sqrt(static_cast<double>(m)) / (static_cast<double>(m) - 1.0);
    EXPECT_NEAR(levels / kDraws, want_levels, 0.02) << "m=" << m;
  }
}

TEST(HnswVisitedTest, MembershipSurvivesGrowthAndTheSwitchToTheBitset) {
  for (const uint32_t nodes : {1000U, 40000U, 30000000U}) {
    for (const size_t visits : {size_t{0}, size_t{6000}, size_t{300000}}) {
      for (const auto walks : {irs::HnswWalks::One, irs::HnswWalks::Many}) {
        irs::HnswVisited visited;
        std::vector<bool> marked(nodes);
        absl::random_internal::pcg32_oneseq_engine rng{irs::kHnswBuildSeed};
        visited.Reset(nodes, visits, walks);
        for (const size_t count : {size_t{0}, size_t{10}, size_t{5000},
                                   size_t{300000}, size_t{10}}) {
          visited.Next();
          irs::TrackedVector<uint32_t> ids;
          for (size_t i = 0; i < count; ++i) {
            const auto id = absl::Uniform<uint32_t>(rng, 0, nodes);
            ASSERT_EQ(visited.TestAndSet(id), marked[id])
              << "nodes " << nodes << " visits " << visits << " count " << count
              << " id " << id;
            marked[id] = true;
            ids.push_back(id);
          }
          for (const auto id : ids) {
            ASSERT_TRUE(visited.Test(id)) << "nodes " << nodes << " id " << id;
          }
          for (size_t i = 0; i < 1000; ++i) {
            const auto id = absl::Uniform<uint32_t>(rng, 0, nodes);
            ASSERT_EQ(visited.Test(id), marked[id])
              << "nodes " << nodes << " id " << id;
          }
          for (const auto id : ids) {
            marked[id] = false;
          }
        }
      }
    }
  }
}

TEST(HnswVisitedTest, ResetForgetsEveryMarkAcrossUniverses) {
  irs::HnswVisited visited;
  visited.Reset(30000000, 0, irs::HnswWalks::One);
  for (uint32_t i = 0; i < 400000; ++i) {
    visited.Set(i * 7);
  }
  visited.Reset(1000, 0, irs::HnswWalks::One);
  for (uint32_t id = 0; id < 1000; ++id) {
    ASSERT_FALSE(visited.Test(id)) << id;
  }
  visited.Set(999);
  visited.Reset(30000000, 0, irs::HnswWalks::One);
  ASSERT_FALSE(visited.Test(999));
  ASSERT_FALSE(visited.Test(7000));
  ASSERT_FALSE(visited.TestAndSet(7000));
  ASSERT_TRUE(visited.Test(7000));
}

TEST(HnswSelectNeighborsTest, TransposedMatchesReference) {
  constexpr uint32_t kD = 6;
  constexpr size_t kNodes = 400;
  std::mt19937 rng{20260901};
  std::normal_distribution<float> nd{0.f, 1.f};
  irs::TrackedVector<float> pts(kNodes * kD);
  for (float& v : pts) {
    v = nd(rng);
  }
  const SelectRefDist dist{.pts = &pts, .d = kD};

  irs::HnswBuildScratch scratch;
  std::uniform_int_distribution<uint32_t> pick{
    0, static_cast<uint32_t>(kNodes) - 1};

  for (int trial = 0; trial < 200; ++trial) {
    const size_t n = 1 + (static_cast<size_t>(rng()) % 64);
    const uint32_t query = pick(rng);
    std::vector<irs::HnswCandidate> cands;
    cands.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const uint32_t node = pick(rng);
      if (node == query) {
        continue;
      }
      cands.push_back({dist.Pair(query, node), node});
    }
    std::ranges::sort(
      cands, [](const auto& l, const auto& r) { return l.score > r.score; });
    cands.erase(std::unique(cands.begin(), cands.end(),
                            [](const auto& l, const auto& r) {
                              return l.node == r.node;
                            }),
                cands.end());
    if (cands.empty()) {
      continue;
    }

    for (const uint32_t limit : {1U, 3U, 8U, 16U, 32U}) {
      const auto want = SelectReference(dist, cands, limit);
      for (const bool cheap : {true, false}) {
        SelectRefDist form{.pts = &pts, .d = kD, .cheap_pair = cheap};
        irs::HnswSelectNeighbors(form, cands, limit, scratch);
        ASSERT_EQ(want, scratch.selected)
          << "trial " << trial << " limit " << limit << " n " << cands.size()
          << " cheap_pair " << cheap;
      }
    }
  }
}

namespace {

struct WalkDist {
  const irs::TrackedVector<float>* pts;
  uint32_t d;
  const float* q = nullptr;

  const float* Row(uint32_t id) const noexcept {
    return pts->data() + static_cast<size_t>(id) * d;
  }

  static irs::score_t Score(const float* x, const float* y,
                            uint32_t d) noexcept {
    float s = 0.f;
    for (uint32_t i = 0; i < d; ++i) {
      const float t = x[i] - y[i];
      s += t * t;
    }
    return -s;
  }

  void SetQuery(uint32_t id) noexcept { q = Row(id); }

  irs::score_t One(uint32_t id) const noexcept { return Score(q, Row(id), d); }

  void Batch(std::span<const uint32_t> ids, irs::score_t* out,
             irs::score_t = 0.f) const noexcept {
    for (size_t i = 0; i < ids.size(); ++i) {
      out[i] = One(ids[i]);
    }
  }

  void Prefetch(uint32_t) const noexcept {}

  bool CheapPair() const noexcept { return true; }

  irs::score_t Pair(uint32_t a, uint32_t b) const noexcept {
    return Score(Row(a), Row(b), d);
  }

  void PairBatch(uint32_t from, std::span<const uint32_t> to,
                 irs::score_t* out) const noexcept {
    for (size_t i = 0; i < to.size(); ++i) {
      out[i] = Pair(from, to[i]);
    }
  }
};

struct HopAccept {
  const std::vector<uint8_t>* admitted;
  std::vector<uint8_t>* handed;
  size_t* unhanded;

  void Prepare(std::span<const uint32_t> hop) const {
    for (const auto node : hop) {
      (*handed)[node] = 1;
    }
  }

  bool operator()(uint32_t node) const {
    if ((*handed)[node] == 0) {
      (*handed)[node] = 1;
      ++*unhanded;
    }
    return (*admitted)[node] != 0;
  }
};

template<irs::HnswWalk Walk>
void CheckWalkAsksPerHop() {
  constexpr uint32_t kD = 8;
  constexpr uint32_t kNodes = 3000;
  constexpr uint32_t kM = 8;
  constexpr uint32_t kEf = 64;
  constexpr size_t kK = 10;
  constexpr size_t kQueries = 50;
  absl::random_internal::pcg32_oneseq_engine rng{20261013};
  std::normal_distribution<float> nd{0.f, 1.f};
  irs::TrackedVector<float> pts(size_t{kNodes} * kD);
  for (float& v : pts) {
    v = nd(rng);
  }
  std::vector<uint8_t> admitted(kNodes);
  for (auto& a : admitted) {
    a = rng() % 4 == 0 ? 1 : 0;
  }

  irs::HnswGraphWriter writer;
  writer.Reset(kNodes, kM);
  absl::random_internal::pcg32_oneseq_engine levels{irs::kHnswBuildSeed};
  uint32_t entry = 0;
  for (uint32_t i = 0; i < kNodes; ++i) {
    writer.SetLevel(i, irs::HnswRandomLevel(levels, kM));
    if (writer.LevelOf(i) > writer.LevelOf(entry)) {
      entry = i;
    }
  }
  writer.AllocateLinks();
  writer.SetEntryPoint(entry);
  WalkDist build{.pts = &pts, .d = kD};
  irs::HnswBuildScratch scratch;
  scratch.search.visited.Reset(kNodes, irs::HnswWalkVisits(kEf, writer.M0()),
                               irs::HnswWalks::Many);
  for (uint32_t i = 0; i < kNodes; ++i) {
    if (i != entry) {
      build.SetQuery(i);
      irs::HnswInsert(writer, i, build, kEf, scratch);
    }
  }
  const auto& graph = writer.Graph();

  irs::TrackedVector<float> query(kD);
  WalkDist dist{.pts = &pts, .d = kD, .q = query.data()};
  irs::HnswSearchScratch s;
  size_t found_plain = 0;
  size_t found_hops = 0;
  for (size_t qi = 0; qi < kQueries; ++qi) {
    for (float& v : query) {
      v = nd(rng);
    }
    std::vector<std::pair<irs::score_t, uint32_t>> truth;
    for (uint32_t n = 0; n < kNodes; ++n) {
      if (admitted[n] != 0) {
        truth.emplace_back(dist.One(n), n);
      }
    }
    std::partial_sort(truth.begin(), truth.begin() + kK, truth.end(),
                      std::greater<>{});
    truth.resize(kK);
    const auto hits = [&](irs::TrackedVector<irs::HnswCandidate> nearest) {
      std::ranges::sort(nearest, [](const auto& l, const auto& r) {
        return l.score > r.score;
      });
      nearest.resize(std::min(nearest.size(), kK));
      size_t hit = 0;
      for (const auto& c : nearest) {
        EXPECT_NE(admitted[c.node], 0) << "node " << c.node;
        hit += std::ranges::any_of(
                 truth, [&](const auto& t) { return t.second == c.node; })
                 ? 1
                 : 0;
      }
      return hit;
    };
    irs::HnswSearchTopK<Walk>(graph, dist, kEf, s,
                              [&](uint32_t n) { return admitted[n] != 0; });
    found_plain += hits(s.nearest);
    std::vector<uint8_t> handed(kNodes, 0);
    size_t unhanded = 0;
    irs::HnswSearchTopK<Walk>(graph, dist, kEf, s,
                              HopAccept{&admitted, &handed, &unhanded});
    EXPECT_LE(unhanded, 1U) << "query " << qi;
    found_hops += hits(s.nearest);
  }
  const double plain =
    static_cast<double>(found_plain) / static_cast<double>(kQueries * kK);
  const double hops =
    static_cast<double>(found_hops) / static_cast<double>(kQueries * kK);
  EXPECT_GE(hops, plain - 0.02) << "plain " << plain << " hops " << hops;
}

}  // namespace

TEST(HnswWalkTest, TwoHopAsksTheAcceptorPerHop) {
  CheckWalkAsksPerHop<irs::HnswWalk::TwoHop>();
}

TEST(HnswWalkTest, PruneAsksTheAcceptorPerHop) {
  CheckWalkAsksPerHop<irs::HnswWalk::Prune>();
}

TEST(HnswWalkTest, BridgeAsksTheAcceptorPerHop) {
  CheckWalkAsksPerHop<irs::HnswWalk::Bridge>();
}

TEST(HnswWalkTest, AdaptiveCrossesOverWhereThePredicateAdmitsNothingNearby) {
  constexpr uint32_t kD = 8;
  constexpr uint32_t kNodes = 3000;
  constexpr uint32_t kM = 16;
  constexpr uint32_t kEf = 64;
  constexpr size_t kK = 10;
  constexpr size_t kQueries = 30;
  absl::random_internal::pcg32_oneseq_engine rng{20261015};
  std::normal_distribution<float> nd{0.f, 1.f};
  irs::TrackedVector<float> pts(size_t{kNodes} * kD);
  for (float& v : pts) {
    v = nd(rng);
  }
  irs::HnswGraphWriter writer;
  writer.Reset(kNodes, kM);
  absl::random_internal::pcg32_oneseq_engine levels{irs::kHnswBuildSeed};
  uint32_t entry = 0;
  for (uint32_t i = 0; i < kNodes; ++i) {
    writer.SetLevel(i, irs::HnswRandomLevel(levels, kM));
    if (writer.LevelOf(i) > writer.LevelOf(entry)) {
      entry = i;
    }
  }
  writer.AllocateLinks();
  writer.SetEntryPoint(entry);
  WalkDist build{.pts = &pts, .d = kD};
  irs::HnswBuildScratch scratch;
  scratch.search.visited.Reset(kNodes, irs::HnswWalkVisits(kEf, writer.M0()),
                               irs::HnswWalks::Many);
  for (uint32_t i = 0; i < kNodes; ++i) {
    if (i != entry) {
      build.SetQuery(i);
      irs::HnswInsert(writer, i, build, kEf, scratch);
    }
  }
  const auto& graph = writer.Graph();

  irs::TrackedVector<float> query(kD);
  WalkDist dist{.pts = &pts, .d = kD, .q = query.data()};
  irs::HnswSearchScratch s;
  s.admit_share = 0.5;
  size_t crossed_random = 0;
  size_t crossed_far = 0;
  size_t found_adaptive = 0;
  size_t found_two_hop = 0;
  for (size_t qi = 0; qi < kQueries; ++qi) {
    for (float& v : query) {
      v = nd(rng);
    }
    std::vector<uint8_t> random(kNodes);
    for (auto& a : random) {
      a = rng() % 2 == 0 ? 1 : 0;
    }
    irs::HnswSearchTopK<irs::HnswWalk::Adaptive>(
      graph, dist, kEf, s, [&](uint32_t n) { return random[n] != 0; });
    crossed_random += s.two_hop ? 1 : 0;
    for (const auto& c : s.nearest) {
      EXPECT_NE(random[c.node], 0) << "node " << c.node;
    }

    std::vector<std::pair<irs::score_t, uint32_t>> by_score;
    for (uint32_t n = 0; n < kNodes; ++n) {
      by_score.emplace_back(dist.One(n), n);
    }
    std::ranges::sort(by_score);
    std::vector<uint8_t> far(kNodes, 0);
    for (size_t i = 0; i < kNodes / 2; ++i) {
      far[by_score[i].second] = 1;
    }
    irs::TrackedVector<uint32_t> truth;
    for (size_t i = kNodes / 2; i-- > kNodes / 2 - kK;) {
      truth.push_back(by_score[i].second);
    }
    const auto hits = [&] {
      size_t hit = 0;
      for (const auto& c : s.nearest) {
        EXPECT_NE(far[c.node], 0) << "node " << c.node;
        hit += std::ranges::find(truth, c.node) != truth.end() ? 1 : 0;
      }
      return hit;
    };
    irs::HnswSearchTopK<irs::HnswWalk::Adaptive>(
      graph, dist, kEf, s, [&](uint32_t n) { return far[n] != 0; });
    crossed_far += s.two_hop ? 1 : 0;
    found_adaptive += hits();
    const auto adaptive_scored = s.scored;
    irs::HnswSearchTopK<irs::HnswWalk::TwoHop>(
      graph, dist, kEf, s, [&](uint32_t n) { return far[n] != 0; });
    found_two_hop += hits();
    EXPECT_EQ(adaptive_scored, s.scored) << "query " << qi;
  }
  EXPECT_EQ(crossed_random, 0U);
  EXPECT_EQ(crossed_far, kQueries);
  EXPECT_GE(found_adaptive + kQueries, found_two_hop)
    << "adaptive " << found_adaptive << " twohop " << found_two_hop;
}

TEST(HnswInsertTest, NodesInsertedTowardsTheGraphStayReachable) {
  constexpr uint32_t kD = 8;
  constexpr uint32_t kHalf = 1500;
  constexpr uint32_t kNodes = 2 * kHalf;
  constexpr uint32_t kM = irs::kHnswDefaultM;
  constexpr size_t kK = 60;
  irs::TrackedVector<float> pts(size_t{kNodes} * kD, 0.f);
  for (uint32_t i = 0; i < kNodes; ++i) {
    pts[size_t{i} * kD] = static_cast<float>(i < kHalf ? kHalf + i : i - kHalf);
  }
  irs::HnswGraphWriter writer;
  writer.Reset(kNodes, kM);
  absl::random_internal::pcg32_oneseq_engine levels{irs::kHnswBuildSeed};
  uint32_t entry = 0;
  for (uint32_t i = 0; i < kNodes; ++i) {
    writer.SetLevel(i, irs::HnswRandomLevel(levels, kM));
    if (writer.LevelOf(i) > writer.LevelOf(entry)) {
      entry = i;
    }
  }
  writer.AllocateLinks();
  writer.SetEntryPoint(entry);
  WalkDist build{.pts = &pts, .d = kD};
  irs::HnswBuildScratch scratch;
  scratch.search.visited.Reset(
    kNodes, irs::HnswWalkVisits(irs::kHnswDefaultEfConstruction, writer.M0()),
    irs::HnswWalks::Many);
  for (uint32_t i = 0; i < kNodes; ++i) {
    if (i != entry) {
      build.SetQuery(i);
      irs::HnswInsert(writer, i, build, irs::kHnswDefaultEfConstruction,
                      scratch);
    }
  }
  const auto& graph = writer.Graph();

  irs::TrackedVector<float> query(kD, 0.f);
  WalkDist dist{.pts = &pts, .d = kD, .q = query.data()};
  irs::HnswSearchScratch s;
  for (const float at : {1500.4f, 1499.6f, 1200.4f, 2200.4f, 10.4f}) {
    query[0] = at;
    irs::HnswSearchTopK(graph, dist, irs::kHnswDefaultEfSearch, s);
    irs::TrackedVector<irs::HnswCandidate> nearest = s.nearest;
    std::ranges::sort(
      nearest, [](const auto& l, const auto& r) { return l.score > r.score; });
    nearest.resize(std::min(nearest.size(), kK));
    std::vector<std::pair<irs::score_t, uint32_t>> truth;
    for (uint32_t n = 0; n < kNodes; ++n) {
      truth.emplace_back(dist.One(n), n);
    }
    std::partial_sort(truth.begin(), truth.begin() + kK, truth.end(),
                      std::greater<>{});
    truth.resize(kK);
    size_t hit = 0;
    for (const auto& c : nearest) {
      hit += std::ranges::any_of(
               truth, [&](const auto& t) { return t.second == c.node; })
               ? 1
               : 0;
    }
    EXPECT_EQ(hit, kK) << "query " << at;
  }
}

class HnswBuildWorkersTest
  : public ::testing::TestWithParam<irs::AnnInfo::Quantizer> {};

TEST_P(HnswBuildWorkersTest, ParallelBuildFindsTheNearestRows) {
  constexpr size_t kRows = 6000;
  constexpr size_t kK = 10;
  const auto quant = GetParam();
  const auto vecs = MakeVectors(kRows, 11);
  const auto workers = TestWorkers();

  tests::IndexOptions opts;
  SetAnn(opts, irs::AnnInfo{
                 .kind = irs::AnnKind::Hnsw,
                 .index_id = kVec,
                 .column_id = kVec,
                 .d = kDim,
                 .metric = irs::VectorMetric::L2Sqr,
                 .quant = quant,
                 .m = 8,
                 .ef_construction = 64,
               });
  opts.workers = &workers;

  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session(std::move(opts));
  {
    auto& trx = writer;
    for (const auto& vec : vecs) {
      auto doc = trx.Insert();
      WriteVectorAt(*doc.Columns(), doc.DocId(), vec);
    }
  }
  dir.Commit(writer);
  const auto reader = dir.Read();
  ASSERT_EQ(kRows, reader.Docs());

  size_t total_hits = 0;
  size_t matched = 0;
  for (const auto& q : MakeVectors(20, 99)) {
    auto filter = MakeKnnFilter(q, irs::VectorMetric::L2Sqr, quant.kind, 128);
    const auto got = RunKnn(reader, filter);
    for (const auto doc :
         BruteForceTopK(vecs, q, irs::VectorMetric::L2Sqr, kK)) {
      ++total_hits;
      matched += std::ranges::find(got, doc) != got.end() ? 1 : 0;
    }
  }
  EXPECT_GE(static_cast<double>(matched) / static_cast<double>(total_hits),
            0.95);
}

INSTANTIATE_TEST_SUITE_P(
  Quants, HnswBuildWorkersTest,
  ::testing::Values(
    irs::AnnInfo::Quantizer{.kind = irs::VectorQuantization::None},
    irs::AnnInfo::Quantizer{.kind = irs::VectorQuantization::PQ, .pq_m = 4}));

TEST(HnswPqGraphTest, ParallelCosineEncodingKeepsASingleRowTail) {
  constexpr auto kMetric = irs::VectorMetric::Cosine;
  constexpr auto kQuant = irs::VectorQuantization::PQ;
  const auto workers = TestWorkers();
  auto options = MakeWriterOptions(kMetric, kQuant);
  options.workers = &workers;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session(std::move(options));
  irs::TrackedVector<float> query(kDim);
  query[0] = 3.f;
  auto longer = query;
  longer[0] = 4.f;
  longer[1] = 3.f;
  for (size_t i = 0; i <= STANDARD_VECTOR_SIZE; ++i) {
    auto doc = writer.Insert();
    if (i == 1 || i == STANDARD_VECTOR_SIZE) {
      WriteVectorAt(*doc.Columns(), doc.DocId(), i == 1 ? longer : query);
    } else {
      WriteNullAt(*doc.Columns(), doc.DocId(), 50.f);
    }
  }
  dir.Commit(writer);
  const auto reader = dir.Read();
  ASSERT_EQ(1U, reader.size());
  auto filter = MakeKnnFilter(query, kMetric, kQuant, 64);
  const std::vector<irs::doc_id_t> expected{STANDARD_VECTOR_SIZE, 1};
  EXPECT_EQ(expected, RunKnn(reader, filter));
}

TEST(HnswPqGraphTest, CoarseCodesLinkNodesAsTheVectorsDo) {
  constexpr uint32_t kD = 64;
  constexpr size_t kRows = 3000;
  const auto vecs = MakeVectors(kRows, 17, kD);
  const auto link_quality = [&](irs::AnnInfo::Quantizer quant) {
    tests::IndexOptions opts;
    SetAnn(opts, irs::AnnInfo{
                   .kind = irs::AnnKind::Hnsw,
                   .index_id = kVec,
                   .column_id = kVec,
                   .d = static_cast<int>(kD),
                   .metric = irs::VectorMetric::L2Sqr,
                   .quant = quant,
                   .m = 8,
                   .ef_construction = 64,
                 });
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    auto writer = dir.Session(std::move(opts));
    AppendBatch(dir, writer, vecs);
    const auto reader = dir.Read();
    EXPECT_EQ(1U, reader.size());
    const auto& segment = (reader)[0];
    const auto& graph = segment.Hnsw(kVec)->Load(irs::Serial).graph;
    size_t links = 0;
    size_t near = 0;
    for (uint32_t node = 0; node < kRows; ++node) {
      const auto want = BruteForceTopK(
        vecs, vecs[node], irs::VectorMetric::L2Sqr, size_t{2} * graph.M0() + 1);
      for (const auto peer : graph.Neighbors(node, 0)) {
        if (peer == irs::kHnswInvalidNode) {
          continue;
        }
        ++links;
        const irs::doc_id_t doc = peer;
        near += std::ranges::find(want, doc) != want.end() ? 1 : 0;
      }
    }
    return static_cast<double>(near) / static_cast<double>(links);
  };
  const double exact = link_quality({.kind = irs::VectorQuantization::None});
  const double coarse =
    link_quality({.kind = irs::VectorQuantization::PQ, .pq_m = 4});
  EXPECT_GE(coarse, exact - 0.02) << "unquantized " << exact;
}
