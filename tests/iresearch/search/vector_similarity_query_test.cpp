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

#include <array>
#include <atomic>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/index/index_meta.hpp>
#include <iresearch/formats/ivf/centroids.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/ann/family.hpp>
#include <iresearch/search/count/make.hpp>
#include <iresearch/search/detail/vector_filter_util.hpp>
#include <iresearch/search/detail/vector_slots.hpp>
#include <iresearch/search/docs/make.hpp>
#include <iresearch/search/filters/vector_exact_filter.hpp>
#include <iresearch/search/filters/vector_radius_filter.hpp>
#include <iresearch/search/filters/vector_similarity_filter.hpp>
#include <iresearch/search/hits/make.hpp>
#include <iresearch/search/queries/vector_similarity_query.hpp>
#include <iresearch/search/scorers/vector_similarity_scorer.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <limits>
#include <map>

#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "search/filter_test_case_base.hpp"
#include "search_fields.hpp"
#include "tests_shared.hpp"

namespace {

using enum duckdb::CompressionType;

inline constexpr irs::field_id kVec = 1;
inline constexpr irs::field_id kName = 2;
inline constexpr uint32_t kDim = 4;

// The kNN query's lead must honor arbitrary interleavings of Next() and
// Seek(): the quantized per-cluster iterator serves docs from a buffered
// posting leaf block whose underlying cursor already sits at the block's last
// doc, so Seek() has to resolve targets from the buffer instead of delegating
// to the (already drained) source. A regression here silently skips docs when
// a pushed-down filter makes the vector side the conjunction lead (see the
// sqllogic counterpart in inverted_index_ivf_filter.test); this drives the
// node directly, with no SQL planner in between.
//
// The iteration tests use no scorer. ScoredLeadAndProbe also checks that
// both execution paths expose distances to the vector scorer.

tests::IndexOptions MakeWriterOptions(
  duckdb::CompressionType compression = COMPRESSION_AUTO,
  uint32_t row_group_size = DEFAULT_ROW_GROUP_SIZE) {
  irs::AnnFieldsByColumn anns;
  anns.Add(kVec, kVec);
  auto columns = [compression](irs::field_id id) -> irs::ColumnOptions {
    irs::ColumnOptions col;
    if (id == kVec) {
      col.compression = compression;
      col.ann_info = irs::AnnInfo{
        .index_id = kVec,
        .column_id = kVec,
        .d = kDim,
        .metric = irs::VectorMetric::L2Sqr,
        .quant = {.kind = irs::VectorQuantization::SQ8},
        .sample_factor = 1.f,
        // Larger than any doc count used here, so every test indexes a single
        // cluster and doc ids map 1:1 onto one posting list.
        .posting_size = 1024,
      };
    }
    return col;
  };
  return {
    .fields =
      tests::FieldOptions(std::move(columns), row_group_size, std::move(anns)),
  };
}

void WriteVectorAt(irs::ColWriter& cs, irs::doc_id_t doc, float x) {
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim);
  auto& cw = cs.OpenColumn(kVec, vtype);
  duckdb::Vector v{vtype, 1};
  auto& child = duckdb::ArrayVector::GetChildMutable(v);
  auto* data = duckdb::FlatVector::GetDataMutable<float>(child);
  data[0] = x;
  for (uint32_t i = 1; i < kDim; ++i) {
    data[i] = 0.f;
  }
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  duckdb::FlatVector::ValidityMutable(child).SetAllValid(kDim);
  duckdb::FlatVector::SetSize(v, 1);
  cw.Append(static_cast<uint64_t>(doc) - irs::doc_limits::min(), v,
            /*count=*/1);
}

// Docs 1..n with emb = [doc, 0, 0, 0].
tests::Reader BuildIndex(
  const ::tests::IndexDir& dir, irs::doc_id_t n,
  const tests::IndexOptions& opts = MakeWriterOptions()) {
  dir.Clear();
  auto writer = dir.Session(opts);
  {
    const duckdb::string_t name_value{"doc", 3};
    for (irs::doc_id_t i = 0; i < n; ++i) {
      auto doc = writer.Insert();
      const auto d = doc.DocId();
      EXPECT_TRUE(doc.WithField(
        kName, irs::StringLayout::kStrings, irs::IndexFeatures::Freq,
        [&](irs::FieldInverter& fld) {
          return fld.InvertKeywords([&](auto&& emit) { emit(name_value, d); });
        }));
      WriteVectorAt(*doc.Columns(), d, d);
    }
  }
  dir.Commit(writer);
  return dir.Read();
}

irs::ByVectorSimilarity MakeKnnFilter() {
  irs::ByVectorSimilarity filter{TestAccount()};
  *filter.mutable_field_id() = kVec;
  auto& opts = *filter.mutable_options();
  opts.query.assign(kDim, 0.f);
  opts.column_id = kVec;
  opts.ann_id = kVec;
  opts.metric = irs::VectorMetric::L2Sqr;
  opts.quant = irs::VectorQuantization::SQ8;
  opts.nprobe = 1000;
  return filter;
}

// The bug only exists on the quantized path; assert the segment provides
// everything PrepareSegment needs to stay on it, so the test cannot silently
// degrade to the raw-rerank path and pass vacuously.
void AssertQuantizedPath(const ::tests::IndexDir& dir,
                         const irs::SegmentView& segment) {
  const auto* tree = segment.Centroids(kVec);
  ASSERT_NE(nullptr, tree);
  ASSERT_FALSE(tree->Empty());
  const auto idx_file =
    dir.Open(irs::FileName(irs::FileName(segment.Id()), irs::kIdxFormatExt),
             duckdb::MappedFileAccess::RANDOM);
  ASSERT_TRUE(idx_file);
  duckdb::InputFileReader idx_in{*idx_file};
  const std::vector<float> query(kDim, 0.f);
  ASSERT_NE(nullptr,
            irs::ReadQuantizerCodebook(
              TestAlloc(), *tree, idx_in, irs::VectorQuantization::SQ8, kDim,
              irs::VectorMetric::L2Sqr, query, irs::CodebookUse::Search));
  const auto* postings = segment.Field(kVec);
  ASSERT_NE(nullptr, postings);
  ASSERT_NE(irs::IndexFeatures::None,
            postings->meta().index_features & irs::IndexFeatures::Vec);
  ASSERT_NE(nullptr, segment.Column(kVec));
}

class VectorSimilarityQueryTest : public ::testing::Test {
 protected:
  void Build(irs::doc_id_t n) {
    _docs = n;
    _reader = BuildIndex(_dir, n);
    ASSERT_EQ(1U, _reader.size());
    ASSERT_EQ(n, _reader.Docs());
    AssertQuantizedPath(_dir, _reader[0]);
    _filter = MakeKnnFilter();
    _prepared.emplace(_filter, _reader, nullptr, nullptr,
                      ::tests::PreparedFilter::CollectMode::Single);
    ASSERT_EQ(1U, _prepared->size());
  }

  std::unique_ptr<::tests::LeadCursor> Execute() {
    auto it = _prepared->ExecuteScored(0, _fetcher);
    EXPECT_NE(nullptr, it);
    EXPECT_FALSE(irs::doc_limits::valid(it->Value()));
    EXPECT_EQ(_docs, _prepared->Estimate(0));
    return it;
  }

  irs::doc_id_t _docs = 0;
  ::tests::IndexDir _dir{irs::DuckDBEngine::Instance().instance(),
                         TestEnv::MemoryRoot()};
  tests::Reader _reader;
  irs::ByVectorSimilarity _filter{TestAccount()};
  TestFetcher _fetcher;
  std::optional<::tests::PreparedFilter> _prepared;
};

TEST_F(VectorSimilarityQueryTest, AdvanceOnly) {
  Build(100);
  auto it = Execute();
  for (irs::doc_id_t doc = 1; doc <= _docs; ++doc) {
    ASSERT_EQ(doc, it->Next());
  }
  ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
}

TEST_F(VectorSimilarityQueryTest, SeekOnly) {
  Build(100);
  auto it = Execute();
  ASSERT_EQ(1, it->Seek(1));
  ASSERT_EQ(42, it->Seek(42));
  ASSERT_EQ(42, it->Seek(42));
  ASSERT_EQ(42, it->Seek(7));
  ASSERT_EQ(100, it->Seek(100));
  ASSERT_TRUE(irs::doc_limits::eof(it->Seek(101)));

  auto beyond = Execute();
  ASSERT_TRUE(irs::doc_limits::eof(beyond->Seek(101)));
}

TEST_F(VectorSimilarityQueryTest, ScoredLeadAndProbe) {
  Build(300);
  irs::ByRadius filter{TestAccount()};
  *filter.mutable_field_id() = kVec;
  auto& opts = *filter.mutable_options();
  opts.query.assign(kDim, 0.f);
  opts.column_id = kVec;
  opts.ann_id = kVec;
  opts.metric = irs::VectorMetric::L2Sqr;
  opts.quant = irs::VectorQuantization::SQ8;
  opts.radius = 100000.f;
  irs::VectorSimilarityScorer scorer;
  tests::PreparedFilter prepared{filter, _reader, &scorer};

  const auto check_scores = [](auto& node, auto&& seek) {
    constexpr std::array<irs::doc_id_t, 6> kDocs{1, 2, 127, 128, 129, 300};
    auto score = node.PrepareScore();
    // Save several slots across posting blocks before scoring the batch.
    for (uint32_t slot = 0; slot < kDocs.size(); ++slot) {
      ASSERT_EQ(kDocs[slot], seek(kDocs[slot]));
      node.FetchScoreArgs(slot);
    }
    std::array<irs::score_t, kDocs.size()> scores;
    score.Score(scores.data(), scores.size());
    for (size_t slot = 0; slot < kDocs.size(); ++slot) {
      const auto x = static_cast<float>(kDocs[slot]);
      EXPECT_EQ(-x * x, scores[slot]);
    }
  };

  {
    SCOPED_TRACE("lead");
    auto lead = prepared.ExecuteScored(0, _fetcher);
    ASSERT_NE(nullptr, lead);
    check_scores(*lead, [&](auto doc) { return lead->Seek(doc); });
  }
  {
    SCOPED_TRACE("probe");
    irs::PlanMemory plan_memory{TestAlloc().Budget()};
    auto probe = prepared.Query(0)->PlanProbe(
      {.memory = plan_memory, .scorer = &scorer, .fetcher = &_fetcher}, _docs);
    ASSERT_NE(nullptr, probe);
    check_scores(*probe, [&](auto doc) { return probe->Probe(doc); });
  }
}

TEST_F(VectorSimilarityQueryTest, RadiusOfAnotherDimensionMatchesNothing) {
  Build(100);
  irs::ByRadius filter{TestAccount()};
  *filter.mutable_field_id() = kVec;
  auto& opts = *filter.mutable_options();
  opts.query.assign(kDim + 1, 0.f);
  opts.column_id = kVec;
  opts.ann_id = kVec;
  opts.metric = irs::VectorMetric::L2Sqr;
  opts.quant = irs::VectorQuantization::SQ8;
  opts.radius = 100000.f;
  const tests::PreparedFilter prepared{filter, _reader};
  ASSERT_EQ(1U, prepared.size());
  ASSERT_NE(nullptr, prepared.Query(0));
  EXPECT_TRUE(irs::QueryBuilder::IsEmpty(*prepared.Query(0)));
}

TEST_F(VectorSimilarityQueryTest, KnnScoresAreTheSameInHitsLeadAndTop) {
  Build(300);
  irs::VectorSimilarityScorer scorer;
  tests::PreparedFilter prepared{_filter, _reader, &scorer};
  const auto* query = prepared.Query(0);
  ASSERT_NE(nullptr, query);

  std::map<irs::doc_id_t, irs::score_t> lead;
  {
    auto docs = prepared.ExecuteScored(0, _fetcher);
    ASSERT_NE(nullptr, docs);
    auto score = docs->PrepareScore();
    while (!irs::doc_limits::eof(docs->Next())) {
      docs->FetchScoreArgs(0);
      _fetcher.Fetch(docs->Value());
      irs::score_t value{};
      score.Score(&value, 1);
      lead.emplace(docs->Value(), value);
    }
  }
  ASSERT_EQ(_docs, lead.size());
  ASSERT_TRUE(absl::c_any_of(lead, [](const auto& hit) {
    const auto x = static_cast<float>(hit.first);
    return hit.second != -x * x;
  }));

  {
    SCOPED_TRACE("hits");
    irs::PlanMemory plan_memory{TestAlloc().Budget()};
    auto hits = query->PlanScored(
      {.memory = plan_memory, .scorer = scorer, .fetcher = _fetcher});
    ASSERT_NE(nullptr, hits);
    std::vector<irs::doc_id_t> docs(_docs + irs::doc_limits::kDocsSlack);
    std::vector<irs::score_t> scores(_docs + irs::doc_limits::kScoresSlack);
    const auto n = hits->Run(irs::doc_limits::min(), irs::doc_limits::eof(),
                             docs.data(), scores.data());
    ASSERT_EQ(_docs, n);
    for (uint32_t i = 0; i != n; ++i) {
      EXPECT_FLOAT_EQ(lead.at(docs[i]), scores[i]) << docs[i];
    }
  }
  {
    SCOPED_TRACE("ann");
    irs::PlanMemory plan_memory{TestAlloc().Budget()};
    auto ann = query->PlanAnn({.memory = plan_memory,
                               .scorer = scorer,
                               .fetcher = _fetcher,
                               .k = _docs});
    ASSERT_NE(nullptr, ann);
    irs::ann::SharedFloor floor{
      _docs, std::numeric_limits<irs::score_t>::lowest(), TestAlloc()};
    irs::ann::Collector collector{floor, _docs, TestAlloc()};
    ann->Run(collector);
    const auto hits = collector.Flush();
    ASSERT_EQ(_docs, hits.size());
    for (const auto& hit : hits) {
      EXPECT_FLOAT_EQ(lead.at(hit.doc), hit.score) << hit.doc;
    }
  }
}

// Single posting leaf block (docs < 128): the first Next() buffers every
// doc, then each Seek() target lands inside that buffer.
TEST_F(VectorSimilarityQueryTest, MixedAdvanceSeekSingleBlock) {
  Build(100);
  {
    auto it = Execute();
    ASSERT_EQ(1, it->Next());
    ASSERT_EQ(5, it->Seek(5));
    ASSERT_EQ(6, it->Next());
    ASSERT_EQ(6, it->Seek(6));
    ASSERT_EQ(6, it->Seek(3));
    ASSERT_EQ(7, it->Next());
    ASSERT_EQ(50, it->Seek(50));
    ASSERT_EQ(51, it->Next());
    ASSERT_EQ(100, it->Seek(100));
    ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
  }
  // Every gap size: Next() to buffer the block, seek over 0..N-2 docs.
  for (irs::doc_id_t target = 2; target <= _docs; ++target) {
    auto it = Execute();
    ASSERT_EQ(1, it->Next());
    ASSERT_EQ(target, it->Seek(target));
    if (target < _docs) {
      ASSERT_EQ(target + 1, it->Next());
    } else {
      ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
    }
  }
}

// Multiple leaf blocks (docs > 128): in-buffer seeks, cross-block seeks, and
// Next() resuming after both.
TEST_F(VectorSimilarityQueryTest, MixedAdvanceSeekMultiBlock) {
  Build(300);
  {
    auto it = Execute();
    ASSERT_EQ(1, it->Next());
    ASSERT_EQ(100, it->Seek(100));
    ASSERT_EQ(101, it->Next());
    ASSERT_EQ(130, it->Seek(130));
    ASSERT_EQ(131, it->Next());
    ASSERT_EQ(256, it->Seek(256));
    ASSERT_EQ(257, it->Next());
    ASSERT_EQ(300, it->Seek(300));
    ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
  }
  {
    auto it = Execute();
    for (irs::doc_id_t doc = 1; doc <= _docs; ++doc) {
      ASSERT_EQ(doc, it->Next());
    }
    ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
  }
  for (irs::doc_id_t target :
       {2u, 127u, 128u, 129u, 200u, 255u, 256u, 257u, 299u, 300u}) {
    auto it = Execute();
    ASSERT_EQ(1, it->Next());
    ASSERT_EQ(target, it->Seek(target));
    if (target < _docs) {
      ASSERT_EQ(target + 1, it->Next());
    } else {
      ASSERT_TRUE(irs::doc_limits::eof(it->Next()));
    }
  }
}

irs::ByVectorExact MakeExactFilter(float x, float radius, bool inclusive) {
  irs::ByVectorExact filter{TestAccount()};
  *filter.mutable_field_id() = kVec;
  auto& opts = *filter.mutable_options();
  opts.query.assign(kDim, 0.f);
  opts.query[0] = x;
  opts.ann_id = kVec;
  opts.metric = irs::VectorMetric::L2Sqr;
  opts.radius = radius;
  opts.inclusive = inclusive;
  return filter;
}

TEST_F(VectorSimilarityQueryTest, ExactRadius) {
  Build(300);
  const auto& segment = (_reader)[0];
  irs::VectorSimilarityScorer scorer;
  for (const bool inclusive : {false, true}) {
    SCOPED_TRACE(inclusive);
    const auto filter = MakeExactFilter(150.f, 9.f, inclusive);
    irs::QueryMemory query_memory{TestAlloc().Budget()};
    irs::PlanMemory plan_memory{TestAlloc().Budget()};
    const auto query = filter.PrepareSegment(segment, {.memory = query_memory});
    ASSERT_NE(nullptr, query);
    std::vector<irs::doc_id_t> want;
    for (irs::doc_id_t doc = inclusive ? 147 : 148;
         doc <= (inclusive ? 153U : 152U); ++doc) {
      want.push_back(doc);
    }

    auto count = irs::count::MakeRoot(*query, {.memory = plan_memory});
    ASSERT_NE(nullptr, count);
    EXPECT_EQ(want.size(),
              count->Run(irs::doc_limits::min(), irs::doc_limits::eof()));

    auto docs = irs::docs::MakeRoot(*query, {.memory = plan_memory});
    ASSERT_NE(nullptr, docs);
    std::vector<irs::doc_id_t> out(_docs);
    out.resize(
      docs->Run(irs::doc_limits::min(), irs::doc_limits::eof(), out.data()));
    EXPECT_EQ(want, out);

    auto hits = irs::hits::MakeRoot(
      *query, {.memory = plan_memory, .scorer = scorer, .fetcher = _fetcher});
    ASSERT_NE(nullptr, hits);
    std::vector<irs::doc_id_t> hit_docs(_docs);
    std::vector<irs::score_t> scores(_docs);
    hit_docs.resize(hits->Run(irs::doc_limits::min(), irs::doc_limits::eof(),
                              hit_docs.data(), scores.data()));
    EXPECT_EQ(want, hit_docs);
    for (size_t i = 0; i < hit_docs.size(); ++i) {
      const auto x = static_cast<float>(hit_docs[i]) - 150.f;
      EXPECT_EQ(-x * x, scores[i]);
    }

    irs::ann::SharedFloor floor{
      _docs, std::numeric_limits<irs::score_t>::lowest(), TestAlloc()};
    irs::ann::Collector collector{floor, _docs, TestAlloc()};
    auto ranked = irs::ann::MakeRoot(*query, {.memory = plan_memory,
                                              .scorer = scorer,
                                              .fetcher = _fetcher,
                                              .k = _docs});
    ASSERT_NE(nullptr, ranked);
    ranked->Run(collector);
    EXPECT_EQ(want.size(), collector.Flush().size());
  }
}

class RerankExactDistancesTest
  : public ::testing::TestWithParam<duckdb::CompressionType> {
 protected:
  static constexpr uint32_t kRowGroup = 64;

  void Build(irs::doc_id_t n) {
    _reader = BuildIndex(_dir, n, MakeWriterOptions(GetParam(), kRowGroup));
    ASSERT_EQ(1U, _reader.size());
    const auto* column = (_reader)[0].Column(kVec);
    ASSERT_NE(nullptr, column);
    const auto* child = column->Child();
    ASSERT_NE(nullptr, child);
    ASSERT_LT(1U, child->DataBlocks().size());
    for (const auto& block : child->DataBlocks()) {
      ASSERT_EQ(duckdb::CompressionTypeToString(GetParam()),
                duckdb::CompressionTypeToString(block.codec->type));
    }
  }

  ::tests::IndexDir _dir{irs::DuckDBEngine::Instance().instance(),
                         TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

TEST_P(RerankExactDistancesTest, Rerank) {
  Build(300);
  const auto& segment = (_reader)[0];
  const std::vector<float> query(kDim, 0.f);
  std::vector<irs::ScoreDoc> hits;
  for (irs::doc_id_t doc :
       {1u, 2u, 3u, 40u, 64u, 65u, 66u, 128u, 129u, 200u, 299u, 300u}) {
    hits.push_back({.doc = doc});
  }
  irs::PlanMemory plan_memory{TestAlloc().Budget()};
  irs::RerankExactDistances(plan_memory, segment, *segment.Column(kVec), kDim,
                            query, irs::VectorMetric::L2Sqr, hits);
  for (const auto& hit : hits) {
    const auto x = static_cast<float>(hit.doc);
    ASSERT_EQ(-x * x, hit.score);
  }
}

INSTANTIATE_TEST_SUITE_P(Codec, RerankExactDistancesTest,
                         ::testing::Values(COMPRESSION_UNCOMPRESSED,
                                           COMPRESSION_ALP));

TEST(RawVectorReaderTest, RowsAcrossBlocksThatDoNotContinueTheirBytesScore) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kDims = 3;
  constexpr uint32_t kRowGroup = 1001;
  constexpr uint64_t kRows = 3 * kRowGroup;
  const auto vtype =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDims);
  const auto coord = [](uint64_t row, uint32_t i) {
    return row >= 2 * kRowGroup
             ? 1.f
             : static_cast<float>((row * 7919 + i * 104729) % 1000) / 8;
  };
  auto& db = irs::DuckDBEngine::Instance().instance();
  ::tests::IndexDir dir{db, TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{db, dir.Tracker("seg"), TestAlloc()};
    auto& cw = w.OpenColumn(
      kId, vtype,
      {.row_group_size = kRowGroup, .compression = COMPRESSION_UNCOMPRESSED});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v{vtype, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<float>(
        duckdb::ArrayVector::GetChildMutable(v));
      for (uint64_t k = 0; k < take; ++k) {
        for (uint32_t i = 0; i < kDims; ++i) {
          data[k * kDims + i] = coord(pos + k, i);
        }
      }
      duckdb::FlatVector::SetSize(v, take);
      cw.Append(v, take);
    }
    ASSERT_TRUE(w.Commit(0));
    dir.Seal("seg", *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(nullptr, col);
  ASSERT_NE(nullptr, col->Child());
  const auto blocks = col->Child()->DataBlocks();
  ASSERT_EQ(3U, blocks.size());
  ASSERT_EQ(COMPRESSION_UNCOMPRESSED, blocks[0].codec->type);
  ASSERT_EQ(COMPRESSION_UNCOMPRESSED, blocks[1].codec->type);
  ASSERT_NE(blocks[0].file_offset + blocks[0].byte_size, blocks[1].file_offset);
  ASSERT_EQ(COMPRESSION_CONSTANT, blocks[2].codec->type);
  const std::vector<float> query{1.f, 2.f, 3.f};
  irs::detail::RawVectorReader reader{*col, r, kDims, TestAlloc()};
  reader.SetQuery(query, irs::VectorMetric::L2Sqr);
  const auto distance = irs::ResolveScoringDistance(irs::VectorMetric::L2Sqr);
  for (const uint64_t first : {kRowGroup - 11, 2 * kRowGroup - 11}) {
    SCOPED_TRACE(first);
    std::vector<irs::doc_id_t> docs;
    for (uint64_t row = first; row < first + 21; ++row) {
      docs.push_back(static_cast<irs::doc_id_t>(row + irs::doc_limits::min()));
    }
    std::vector<irs::score_t> scores(docs.size());
    reader.ComputeDistances(docs, scores);
    for (size_t k = 0; k < docs.size(); ++k) {
      std::array<float, kDims> row;
      for (uint32_t i = 0; i < kDims; ++i) {
        row[i] = coord(first + k, i);
      }
      EXPECT_EQ(
        distance(reinterpret_cast<const irs::byte_type*>(query.data()),
                 reinterpret_cast<const irs::byte_type*>(row.data()), kDims),
        scores[k])
        << "row " << first + k;
    }
  }
}

}  // namespace
