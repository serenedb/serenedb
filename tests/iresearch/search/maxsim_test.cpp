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

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/maxsim.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/vector_similarity.hpp"
#include "iresearch/search/match/vector_slots.hpp"
#include "iresearch/utils/distance/array_kernels.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/list.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr irs::field_id kVec = 1;
constexpr irs::field_id kTag = 2;
constexpr uint32_t kDim = 16;
constexpr uint32_t kRows = 1200;
constexpr uint32_t kSharedLists = 97;
constexpr uint32_t kQueries = 8;

struct MaxSimCase {
  irs::AnnKind kind;
  uint32_t lists;
};

uint32_t TokensOf(uint32_t list) { return list % 11 == 0 ? 0 : 1 + list % 5; }

bool IsNull(uint32_t row) { return row % 13 == 0; }

std::vector<float> UnitVectors(size_t n, uint32_t seed) {
  std::mt19937 rng{seed};
  std::normal_distribution<float> dist;
  std::vector<float> out(n * kDim);
  for (size_t i = 0; i < n; ++i) {
    const std::span<float> v{out.data() + i * kDim, kDim};
    float norm = 0;
    for (auto& x : v) {
      x = dist(rng);
      norm += x * x;
    }
    for (auto& x : v) {
      x /= std::sqrt(norm);
    }
  }
  return out;
}

void WriteTokensAt(irs::ColWriter& cs, irs::doc_id_t doc,
                   std::span<const float> tokens, bool null) {
  const auto type = duckdb::LogicalType::LIST(
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kDim));
  auto& cw = cs.OpenColumn(kVec, type);
  duckdb::Vector v{type, 1};
  const auto count = tokens.size() / kDim;
  duckdb::ListVector::Reserve(v, count);
  auto& arrays = duckdb::ListVector::GetChildMutable(v);
  auto& values = duckdb::ArrayVector::GetChildMutable(arrays);
  absl::c_copy(tokens, duckdb::FlatVector::GetDataMutable<float>(values));
  duckdb::FlatVector::ValidityMutable(arrays).SetAllValid(count);
  duckdb::FlatVector::ValidityMutable(values).SetAllValid(count * kDim);
  duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(v)[0] = {0, count};
  duckdb::ListVector::SetListSize(v, count);
  duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
  if (null) {
    duckdb::FlatVector::SetNull(v, 0, true);
  }
  duckdb::FlatVector::SetSize(v, 1);
  cw.Append(doc, v, 1);
}

class MaxSimTest : public ::testing::TestWithParam<MaxSimCase> {
 protected:
  void SetUp() final {
    const irs::AnnInfo ann{
      .kind = GetParam().kind,
      .index_id = kVec,
      .column_id = kVec,
      .d = static_cast<int>(kDim),
      .metric = irs::VectorMetric::InnerProduct,
      .quant = {.kind = irs::VectorQuantization::None},
      .sample_factor = 1.f,
      .posting_size = 64,
      .m = 8,
      .ef_construction = 64,
    };
    irs::AnnFieldsByColumn anns;
    anns[kVec].push_back(kVec);
    auto columns = [ann](irs::field_id id) {
      irs::ColumnOptions col;
      if (id == kVec) {
        col.ann_info = ann;
      }
      return col;
    };
    const tests::IndexOptions opts{
      .fields = tests::FieldOptions(
        std::move(columns), duckdb::DEFAULT_ROW_GROUP_SIZE, std::move(anns)),
    };
    uint32_t total = 0;
    for (uint32_t list = 0; list < GetParam().lists; ++list) {
      _first.push_back(total);
      total += TokensOf(list);
    }
    _first.push_back(total);
    _tokens = UnitVectors(total, 7);
    for (uint32_t row = 0; row < kRows; ++row) {
      _pairs += static_cast<uint32_t>(Tokens(row).size() / kDim);
    }
    auto writer = _dir.Session(opts);
    {
      const duckdb::string_t even{"even", 4};
      const duckdb::string_t odd{"odd", 3};
      for (uint32_t row = 0; row < kRows; ++row) {
        auto doc = writer.Insert();
        const auto d = doc.DocId();
        EXPECT_TRUE(doc.WithField(kTag, irs::StringLayout::kStrings,
                                  irs::IndexFeatures::Freq,
                                  [&](irs::FieldInverter& fld) {
                                    return fld.InvertKeywords([&](auto&& emit) {
                                      emit(d % 2 == 0 ? even : odd, d);
                                    });
                                  }));
        WriteTokensAt(*doc.Columns(), d, Tokens(row), IsNull(row));
      }
    }
    _dir.Commit(writer);
    _reader = _dir.Read();
    ASSERT_EQ(1U, _reader.size());
    _queries = UnitVectors(kQueries, 11);
  }

  std::span<const float> Tokens(uint32_t row) const {
    if (IsNull(row)) {
      return {};
    }
    const auto list = row % GetParam().lists;
    return std::span<const float>{_tokens}.subspan(
      size_t{_first[list]} * kDim,
      size_t{_first[list + 1] - _first[list]} * kDim);
  }

  float BruteForce(uint32_t row, std::span<const float> queries) const {
    const auto tokens = Tokens(row);
    std::vector<float> best(queries.size() / kDim,
                            std::numeric_limits<float>::lowest());
    duckdb::MaxSimAccumulate(queries.data(), best.size(), tokens.data(),
                             tokens.size() / kDim, kDim, best.data());
    return duckdb::MaxSimSum(best.data(), best.size());
  }

  irs::ByVectorSimilarityOptions Options() const {
    irs::ByVectorSimilarityOptions opts;
    opts.column_id = kVec;
    opts.ann_id = kVec;
    opts.metric = irs::VectorMetric::InnerProduct;
    opts.ef_search = _pairs;
    opts.min_ef = opts.ef_search;
    opts.top_k = 10;
    opts.posting_size = 64;
    opts.maxsim = true;
    opts.maxsim_depth = _pairs;
    opts.inner = _inner;
    return opts;
  }

  void Remove(const std::function<bool(irs::doc_id_t)>& removed) {
    irs::DocRemovalBuilder removal;
    for (irs::doc_id_t doc = 0; doc < static_cast<irs::doc_id_t>(kRows);
         ++doc) {
      if (removed(doc)) {
        removal.Add(0, doc);
      }
    }
    _dir.Remove(*std::move(removal).Finish(_reader));
    _reader = _dir.Read();
    ASSERT_EQ(1U, _reader.size());
  }

  std::vector<uint32_t> Ends(uint32_t per_query) const {
    std::vector<uint32_t> ends;
    for (uint32_t end = per_query; end <= kQueries; end += per_query) {
      ends.push_back(end);
    }
    return ends;
  }

  void ExpectExhaustive(uint32_t per_query,
                        const std::function<bool(irs::doc_id_t)>& admitted) {
    const auto& segment = _reader[0];
    ASSERT_NE(nullptr, segment.Base().Reader().Entries(kVec));
    irs::ann::MaxSimCandidates candidates;
    const auto ends = Ends(per_query);
    candidates.Search(kDim, segment, {}, Options(), 1 << 20, _queries, ends);
    for (uint32_t g = 0; g < ends.size(); ++g) {
      const auto queries = std::span<const float>{_queries}.subspan(
        size_t{g} * per_query * kDim, size_t{per_query} * kDim);
      const auto group = candidates.Group(g);
      size_t expected = 0;
      for (uint32_t row = 0; row < kRows; ++row) {
        expected += !Tokens(row).empty() && admitted(row);
      }
      ASSERT_EQ(expected, group.size()) << "group " << g;
      for (size_t i = 0; i < group.size(); ++i) {
        const auto doc = group[i].doc;
        if (i != 0) {
          EXPECT_LT(group[i - 1].doc, doc);
        }
        EXPECT_TRUE(admitted(doc)) << doc;
        EXPECT_NEAR(BruteForce(doc, queries), group[i].upper, 1e-4f) << doc;
      }
    }
  }

  ::tests::IndexDir _dir{TestEnv::MemoryRoot()};
  tests::Reader _reader;
  std::vector<uint32_t> _first;
  std::vector<float> _tokens;
  std::vector<float> _queries;
  uint32_t _pairs = 0;
  std::shared_ptr<const irs::Filter> _inner;
};

TEST_P(MaxSimTest, EntriesMapRowsAndListsBothWays) {
  const auto& segment = _reader[0];
  const auto* entries = segment.Base().Reader().Entries(kVec);
  ASSERT_NE(nullptr, entries);
  irs::detail::RawVectorReader reader{*segment.Column(kVec)->Child(),
                                      segment.Base().Reader(), kDim};
  for (uint32_t row = 0; row < kRows; ++row) {
    const auto tokens = Tokens(row);
    const auto first = entries->First(row);
    ASSERT_EQ(tokens.size() / kDim, entries->End(row) - first) << row;
    for (auto entry = first; entry < entries->End(row); ++entry) {
      ASSERT_LT(entry, entries->Count()) << row;
      const auto* vec = reader.Row(entry);
      ASSERT_TRUE(std::equal(vec, vec + kDim,
                             tokens.data() + size_t{entry - first} * kDim))
        << row;
      ASSERT_TRUE(absl::c_binary_search(entries->RowsOf(entry), row)) << entry;
    }
  }
  for (uint32_t entry = 0; entry < entries->Count(); ++entry) {
    const auto rows = entries->RowsOf(entry);
    ASSERT_FALSE(rows.empty()) << entry;
    ASSERT_TRUE(absl::c_is_sorted(rows)) << entry;
    for (const auto row : rows) {
      ASSERT_LE(entries->First(row), entry) << row;
      ASSERT_LT(entry, entries->End(row)) << row;
    }
  }
  if (GetParam().lists < kRows) {
    EXPECT_LT(entries->Count(), _pairs);
  }
}

TEST_P(MaxSimTest, ExhaustiveBoundsAreTheExactScores) {
  ExpectExhaustive(1, [](irs::doc_id_t) { return true; });
  ExpectExhaustive(4, [](irs::doc_id_t) { return true; });
}

TEST_P(MaxSimTest, DepthCountsEntriesBeforeExpandingSharedLists) {
  const auto& segment = _reader[0];
  const auto* entries = segment.Base().Reader().Entries(kVec);
  ASSERT_NE(nullptr, entries);
  irs::ann::MaxSimCandidates candidates;
  auto opts = Options();
  const uint32_t ends[] = {1};
  for (const uint32_t depth : {1U, 2U, 1U}) {
    opts.maxsim_depth = depth;
    const auto query = Tokens(depth).first(kDim);
    candidates.Search(kDim, segment, {}, opts, 1 << 20, query, ends);
    const auto group = candidates.Group(0);
    const auto owners = entries->RowsOf(entries->First(depth));
    ASSERT_GE(group.size(), owners.size());
    for (const auto doc : owners) {
      EXPECT_TRUE(absl::c_any_of(group, [doc](const auto& hit) {
        return hit.doc == static_cast<irs::doc_id_t>(doc);
      }));
    }
    if (depth == 1) {
      EXPECT_EQ(group.size(), owners.size());
    }
  }
}

TEST_P(MaxSimTest, FilterAdmitsRows) {
  auto even = std::make_shared<irs::ByTerm>();
  *even->mutable_field_id() = kTag;
  even->mutable_options()->term =
    irs::ViewCast<irs::byte_type>(std::string_view{"even"});
  _inner = std::move(even);
  ExpectExhaustive(2, [](irs::doc_id_t doc) { return doc % 2 == 0; });
}

TEST_P(MaxSimTest, RemovalsDropRows) {
  Remove([](irs::doc_id_t doc) { return doc % 3 == 0; });
  ExpectExhaustive(2, [](irs::doc_id_t doc) { return doc % 3 != 0; });
}

TEST_P(MaxSimTest, FewRowsAreScoredWhateverTheEffort) {
  const auto kept = [](uint32_t row) { return row % 100 == 1; };
  Remove([&](irs::doc_id_t doc) { return !kept(doc); });
  const auto& segment = _reader[0];
  irs::ann::MaxSimCandidates candidates;
  const auto ends = Ends(2);
  candidates.Search(kDim, segment, {}, Options(), 4, _queries, ends);
  for (uint32_t g = 0; g < ends.size(); ++g) {
    const auto queries = std::span<const float>{_queries}.subspan(
      size_t{g} * 2 * kDim, size_t{2} * kDim);
    std::vector<irs::doc_id_t> found;
    for (const auto& bound : candidates.Group(g)) {
      found.push_back(bound.doc);
      EXPECT_NEAR(BruteForce(bound.doc, queries), bound.upper, 1e-4f);
      EXPECT_TRUE(bound.exact);
    }
    std::vector<irs::doc_id_t> expected;
    for (uint32_t row = 0; row < kRows; ++row) {
      if (kept(row) && !Tokens(row).empty()) {
        expected.push_back(static_cast<irs::doc_id_t>(row));
      }
    }
    EXPECT_EQ(expected, found) << "group " << g;
  }
}

TEST_P(MaxSimTest, RescoreReadsEveryVectorOfTheRow) {
  const auto& segment = _reader[0];
  const auto* entries = segment.Base().Reader().Entries(kVec);
  ASSERT_NE(nullptr, entries);
  irs::detail::RawVectorReader reader{*segment.Column(kVec)->Child(),
                                      segment.Base().Reader(), kDim};
  reader.SetMaxSim(_queries, *entries);
  const auto pair = std::span<const float>{_queries}.first(2 * kDim);
  for (uint32_t row = 0; row < kRows; ++row) {
    const auto doc = static_cast<irs::doc_id_t>(row);
    if (Tokens(row).empty()) {
      EXPECT_TRUE(std::isnan(reader.MaxSim(doc))) << row;
      continue;
    }
    EXPECT_EQ(BruteForce(row, _queries), reader.MaxSim(doc)) << row;
    EXPECT_EQ(BruteForce(row, pair), reader.MaxSim(doc, pair)) << row;
  }
}

INSTANTIATE_TEST_SUITE_P(
  Kinds, MaxSimTest,
  ::testing::Values(MaxSimCase{irs::AnnKind::Ivf, kRows},
                    MaxSimCase{irs::AnnKind::Hnsw, kRows},
                    MaxSimCase{irs::AnnKind::Ivf, kSharedLists},
                    MaxSimCase{irs::AnnKind::Hnsw, kSharedLists}),
  [](const auto& info) {
    return absl::StrCat(magic_enum::enum_name(info.param.kind),
                        info.param.lists == kRows ? "_distinct" : "_shared");
  });

}  // namespace
