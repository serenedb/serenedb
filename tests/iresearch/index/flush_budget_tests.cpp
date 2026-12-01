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
#include <absl/strings/str_cat.h>

#include <duckdb/common/exception.hpp>
#include <duckdb/common/vector/array_vector.hpp>
#include <duckdb/storage/buffer_manager.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <random>
#include <string>

#include "index/doc_generator.hpp"
#include "index_dir.hpp"
#include "tests_param.hpp"
#include "tests_shared.hpp"

namespace {

duckdb::DatabaseInstance& Db() {
  return irs::DuckDBEngine::Instance().instance();
}

duckdb::BufferManager& Manager() {
  return duckdb::BufferManager::GetBufferManager(Db());
}

class NoMemoryHeadroom {
 public:
  NoMemoryHeadroom() : _old{Manager().GetMaxMemory()} {
    Manager().SetMemoryLimit(Manager().GetUsedMemory());
  }
  ~NoMemoryHeadroom() { Manager().SetMemoryLimit(_old); }

 private:
  size_t _old;
};

constexpr irs::field_id kTermFieldId = tests::FieldIdFor("budget_terms");
constexpr irs::field_id kMarkId = tests::FieldIdFor("budget_mark");
constexpr irs::field_id kVec = tests::FieldIdFor("budget_vector");
constexpr size_t kTermDocs = 50000;

void Mark(const irs::SegmentWriter::Batch& doc, size_t i) {
  tests::StringField mark{"budget_mark", i % 3 == 0 ? "drop" : "keep"};
  mark.id = kMarkId;
  ASSERT_TRUE(tests::InsertFields(doc, &mark, &mark + 1));
}

void InsertMarkedTerms(irs::SegmentSession& session, size_t first,
                       size_t count) {
  for (size_t i = first; i < first + count; ++i) {
    const auto value = absl::StrCat("term", i);
    tests::StringField field{"budget_terms", value, irs::IndexFeatures::Norm};
    field.id = kTermFieldId;
    auto doc = session.Insert();
    ASSERT_TRUE(tests::InsertFields(doc, &field, &field + 1));
    Mark(doc, i);
  }
}

void InsertVectors(irs::SegmentSession& session, size_t rows, uint32_t d) {
  const auto type = duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, d);
  std::mt19937 rng{7};
  std::uniform_real_distribution<float> dist{-1.f, 1.f};
  for (size_t i = 0; i < rows; ++i) {
    auto doc = session.Insert();
    auto& cw = doc.Columns()->OpenColumn(kVec, type);
    duckdb::Vector v{type, 1};
    auto& child = duckdb::ArrayVector::GetChildMutable(v);
    auto* data = duckdb::FlatVector::GetDataMutable<float>(child);
    for (uint32_t j = 0; j < d; ++j) {
      data[j] = dist(rng);
    }
    duckdb::FlatVector::ValidityMutable(v).SetAllValid(1);
    duckdb::FlatVector::ValidityMutable(child).SetAllValid(d);
    duckdb::FlatVector::SetSize(v, 1);
    cw.Append(static_cast<uint64_t>(doc.DocId()) - irs::doc_limits::min(), v,
              /*count=*/1);
  }
}

tests::IndexOptions WithAnn(irs::AnnInfo ann) {
  irs::AnnFieldsByColumn anns;
  anns[ann.column_id].push_back(ann.index_id);
  tests::IndexOptions opts;
  opts.fields = tests::FieldOptions(
    [ann = std::move(ann)](irs::field_id id) {
      irs::ColumnOptions col;
      if (id == ann.index_id) {
        col.ann_info = ann;
      }
      return col;
    },
    DEFAULT_ROW_GROUP_SIZE, std::move(anns));
  return opts;
}

struct VectorCase {
  irs::AnnKind kind;
  irs::VectorQuantization quant;
  uint32_t d;
  size_t rows;
};

class VectorFlushBudgetTest : public TestBase,
                              public ::testing::WithParamInterface<VectorCase> {
};

irs::AnnInfo AnnInfoOf(const VectorCase& c) {
  return {
    .kind = c.kind,
    .index_id = kVec,
    .column_id = kVec,
    .d = static_cast<int>(c.d),
    .metric = irs::VectorMetric::L2Sqr,
    .quant = {.kind = c.quant,
              .pq_m = c.quant == irs::VectorQuantization::PQ ? c.d / 4 : 0,
              .nb_bits = c.quant == irs::VectorQuantization::TQ ||
                             c.quant == irs::VectorQuantization::RaBitQ
                           ? 4U
                           : 0U},
    .sample_factor = 0.2f,
    .posting_size = 256,
    .m = 8,
    .ef_construction = 32,
  };
}

TEST_P(VectorFlushBudgetTest, BuildWorkersGiveTheirMemoryBack) {
  const auto [kind, quant, d, rows] = GetParam();
  const auto base = TrackedMemory();
  {
    const auto dir = tests::LocalDirectory(this);
    auto session = dir->Session(WithAnn(AnnInfoOf(GetParam())));
    InsertVectors(session, rows, d);
    dir->Commit(session);
    const auto reader = dir->Read();
    ASSERT_EQ(1, reader.size());
    EXPECT_EQ(rows, reader.Docs());
  }
  EXPECT_EQ(base, TrackedMemory());
}

std::string VectorCaseName(const ::testing::TestParamInfo<VectorCase>& info) {
  return absl::StrCat(info.param.kind == irs::AnnKind::Ivf ? "Ivf" : "Hnsw",
                      static_cast<int>(info.param.quant), "D", info.param.d,
                      "Rows", info.param.rows);
}

INSTANTIATE_TEST_SUITE_P(
  FlushBudget, VectorFlushBudgetTest,
  ::testing::Values(
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::None, 64, 20000},
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::SQ8, 64, 20000},
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::PQ, 64, 20000},
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::RaBitQ, 64, 20000},
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::BQ, 64, 20000},
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::None, 256, 4000},
    VectorCase{irs::AnnKind::Ivf, irs::VectorQuantization::None, 8, 2000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::None, 64, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::SQ8, 64, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::PQ, 64, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::BQ, 64, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::TQ, 64, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::None, 256, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::SQ8, 256, 3000},
    VectorCase{irs::AnnKind::Hnsw, irs::VectorQuantization::SQ8, 8, 40000}),
  VectorCaseName);

constexpr size_t kMergeSegments = 3;

TEST(MergeBudgetTest, CompactionWithoutHeadroomFailsAndKeepsItsSegments) {
  const tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  for (size_t s = 0; s < kMergeSegments; ++s) {
    auto session = dir.Session();
    InsertMarkedTerms(session, s * kTermDocs, kTermDocs);
    dir.Commit(session);
  }
  const auto files = [&] {
    auto names = dir.Files();
    absl::c_sort(names);
    return names;
  };
  const auto policy =
    irs::index_utils::MakePolicy(irs::index_utils::CompactionCount{});
  const auto before = files();
  {
    NoMemoryHeadroom limit;
    EXPECT_THROW(dir.Merge(policy), duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(before, files());
  EXPECT_EQ(kMergeSegments, dir.Read().size());
  EXPECT_EQ(kMergeSegments * kTermDocs, dir.Read().LiveDocs());

  EXPECT_NE(0, dir.Merge(policy));
  const auto merged = dir.Read();
  EXPECT_EQ(1, merged.size());
  EXPECT_EQ(kMergeSegments * kTermDocs, merged.LiveDocs());
}

}  // namespace
