////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2017 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <functional>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/merge/sort_spec.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/string.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/index_tests.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"
#include "utils/write_helpers.hpp"

namespace {

class SegmentWriterTests : public TestBase {};

constexpr irs::field_id kKeyColumn = 0;
constexpr irs::field_id kPayloadColumn = 1;
constexpr irs::field_id kKeyField = 1;
constexpr irs::doc_id_t kStagedDocs = 3 * STANDARD_VECTOR_SIZE + 17;

struct RawField {
  std::string_view value;
  std::string_view Name() const { return "raw"; }
  bool Write(duckdb::WriteStream& out) const {
    out.WriteData(irs::ViewCast<irs::byte_type>(value).data(), value.size());
    return true;
  }
};

struct KeyField {
  irs::IndexFeatures GetIndexFeatures() const {
    return irs::IndexFeatures::None;
  }
  irs::analysis::Tokenizer& GetTokens() const { return _stream; }
  std::string_view Value() const { return value; }
  std::string_view Name() const { return "key"; }
  irs::field_id Id() const noexcept { return kKeyField; }

  std::string_view value;
  mutable irs::KeywordTokenizer _stream;
};

irs::SegmentWriterOptions SortedOptions(const std::vector<irs::SortKey>* spec) {
  return {.sort = spec};
}

tests::IndexDir MemoryDir() {
  return {irs::DuckDBEngine::Instance().instance(), TestEnv::MemoryRoot()};
}

std::vector<std::string> BlobValues(const irs::SegmentView& segment,
                                    irs::field_id column) {
  std::vector<std::string> out;
  for (const auto& value : tests::merge::LiveValues(segment, column)) {
    out.push_back(value.IsNull() ? "<null>" : duckdb::StringValue::Get(value));
  }
  return out;
}

}  // namespace

TEST_F(SegmentWriterTests, memory_index_field) {
  struct FieldT {
    irs::IndexFeatures GetIndexFeatures() const {
      return irs::IndexFeatures::None;
    }
    irs::analysis::Tokenizer& GetTokens() const { return _stream; }
    std::string_view Value() const { return "true"; }
    std::string_view Name() const { return "test_field"; }
    irs::field_id Id() const noexcept { return 1; }
    mutable irs::KeywordTokenizer _stream;
  };

  FieldT field;

  const irs::SegmentWriterOptions options{};

  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer =
      std::make_unique<irs::SegmentWriter>(dir.Directory(), options);
    writer->Start(1);

    ASSERT_EQ(0, writer->MemoryActive());

    for (size_t i = 0; i < 100; ++i) {
      irs::SegmentWriter::Batch batch{*writer};
      ASSERT_TRUE(writer->Valid());
      ASSERT_TRUE(tests::InsertField(*writer, batch.DocId(), field));
      ASSERT_TRUE(writer->Valid());
    }

    ASSERT_LT(0, writer->MemoryActive());

    writer->Clear();

    ASSERT_EQ(0, writer->MemoryActive());
  }
  // write as batch
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer =
      std::make_unique<irs::SegmentWriter>(dir.Directory(), options);
    writer->Start(1);

    ASSERT_EQ(0, writer->MemoryActive());

    std::optional<irs::SegmentWriter::Batch> batch;
    batch.emplace(*writer, 100);
    ASSERT_EQ(irs::doc_limits::min(), batch->DocId());
    ASSERT_TRUE(writer->Valid());
    ASSERT_EQ(100, writer->Docs());
    for (irs::doc_id_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(
        tests::InsertField(*writer, i + irs::doc_limits::min(), field));
      ASSERT_TRUE(writer->Valid());
    }
    batch.reset();
    ASSERT_LT(0, writer->MemoryActive());

    writer->Clear();

    ASSERT_EQ(0, writer->MemoryActive());
  }
}

// The sorted variants (six tests below) require the segment-writer's
// comparator path through the new cs, which isn't implemented yet
// (sorted-index support is a Phase-2+ item). They're kept as named test
// shells under GTEST_SKIP so the suite catalogue records that the
// coverage is intentionally deferred.
//
// The two unsorted variants exercise block ingest via tests::InsertField
// (no `Action::STORE` template parameter anymore -- the action split was
// removed when the analyzer-output column was separated from INCLUDE
// columns, task #48).

namespace {

struct StoredField {
  std::string_view name_;
  std::string_view value_;
  std::string_view Name() const { return name_; }
  irs::IndexFeatures GetIndexFeatures() const {
    return irs::IndexFeatures::None;
  }
  bool Write(duckdb::WriteStream& out) const {
    tests::WriteStr(out, value_);
    return true;
  }
};

}  // namespace

TEST_F(SegmentWriterTests, memory_store_field_unsorted) {
  const irs::SegmentWriterOptions options{};

  StoredField field{.name_ = "test_field", .value_ = "hello"};

  // --- (1) Per-doc loop: begin() / store / commit ------------------------
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer =
      std::make_unique<irs::SegmentWriter>(dir.Directory(), options);
    ASSERT_EQ(0u, writer->MemoryActive());
    writer->Start(1);
    ASSERT_EQ(0u, writer->MemoryActive());

    for (size_t i = 0; i < 100; ++i) {
      irs::SegmentWriter::Batch batch{*writer};
      ASSERT_TRUE(writer->Valid());
      irs::tests::StoreFieldAt(*writer->Columns(), /*id=*/0, batch.DocId(),
                               field);
      ASSERT_TRUE(writer->Valid());
    }
    ASSERT_LT(0u, writer->StagedColumnBytes());
    ASSERT_EQ(100u, writer->Docs());
    writer->Clear();
    ASSERT_EQ(0u, writer->StagedColumnBytes());
  }

  // --- (2) Batched: one begin(ctx, 100), then store/commit per row ------
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer =
      std::make_unique<irs::SegmentWriter>(dir.Directory(), options);
    ASSERT_EQ(0u, writer->MemoryActive());
    writer->Start(1);

    std::optional<irs::SegmentWriter::Batch> batch;
    batch.emplace(*writer, 100);
    ASSERT_EQ(irs::doc_limits::min(), batch->DocId());
    ASSERT_TRUE(writer->Valid());
    ASSERT_EQ(100u, writer->Docs());
    for (irs::doc_id_t i = 0; i < 100; ++i) {
      const auto doc = i + irs::doc_limits::min();
      irs::tests::StoreFieldAt(*writer->Columns(), /*id=*/0, doc, field);
      ASSERT_TRUE(writer->Valid());
    }
    batch.reset();
    ASSERT_LT(0u, writer->StagedColumnBytes());
    writer->Clear();
    ASSERT_EQ(0u, writer->StagedColumnBytes());
  }
}

TEST_F(SegmentWriterTests, memory_index_store_field_unsorted) {
  // Index + store: indexed field uses insert(field), stored bytes go to
  // the cs blob column. Same setup as memory_store_field_unsorted but
  // with a real tokenizer-bearing field driven through insert().
  const irs::SegmentWriterOptions options{};

  struct IndexedField {
    irs::IndexFeatures GetIndexFeatures() const {
      return irs::IndexFeatures::None;
    }
    irs::analysis::Tokenizer& GetTokens() const { return _stream; }
    std::string_view Value() const { return "true"; }
    std::string_view Name() const { return "indexed_field"; }
    irs::field_id Id() const noexcept { return 1; }
    bool Write(duckdb::WriteStream& out) const {
      tests::WriteStr(out, std::string_view{"hello"});
      return true;
    }
    mutable irs::KeywordTokenizer _stream;
  };

  IndexedField field;

  // --- (1) Per-doc loop: begin() / insert / store / commit ----------------
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer =
      std::make_unique<irs::SegmentWriter>(dir.Directory(), options);
    writer->Start(1);

    for (size_t i = 0; i < 100; ++i) {
      irs::SegmentWriter::Batch batch{*writer};
      ASSERT_TRUE(writer->Valid());
      ASSERT_TRUE(::tests::InsertField(*writer, batch.DocId(), field));
      irs::tests::StoreFieldAt(*writer->Columns(), /*id=*/0, batch.DocId(),
                               field);
      ASSERT_TRUE(writer->Valid());
    }
    ASSERT_LT(0u, writer->MemoryActive());
    ASSERT_EQ(100u, writer->Docs());
    writer->Clear();
    ASSERT_EQ(0u, writer->MemoryActive());
  }

  // --- (2) Batched: one begin(ctx, 100), per-doc insert+store+commit -----
  {
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    auto writer =
      std::make_unique<irs::SegmentWriter>(dir.Directory(), options);
    writer->Start(1);

    std::optional<irs::SegmentWriter::Batch> batch;
    batch.emplace(*writer, 100);
    ASSERT_EQ(irs::doc_limits::min(), batch->DocId());
    ASSERT_TRUE(writer->Valid());
    ASSERT_EQ(100u, writer->Docs());
    for (irs::doc_id_t i = 0; i < 100; ++i) {
      const auto doc = i + irs::doc_limits::min();
      ASSERT_TRUE(::tests::InsertField(*writer, doc, field));
      irs::tests::StoreFieldAt(*writer->Columns(), /*id=*/0, doc, field);
      ASSERT_TRUE(writer->Valid());
    }
    batch.reset();
    ASSERT_LT(0u, writer->MemoryActive());
    writer->Clear();
    ASSERT_EQ(0u, writer->MemoryActive());
  }
}

TEST_F(SegmentWriterTests, memory_store_sorted_field) {
  const std::vector<irs::SortKey> spec{{{.column = kKeyColumn}}};
  for (const bool batched : {false, true}) {
    SCOPED_TRACE(batched);
    const auto dir = MemoryDir();
    auto writer = std::make_unique<irs::SegmentWriter>(dir.Directory(),
                                                       SortedOptions(&spec));
    ASSERT_EQ(0u, writer->MemoryActive());
    writer->Start(1);
    ASSERT_EQ(0u, writer->MemoryActive());
    std::optional<irs::SegmentWriter::Batch> batch;
    if (batched) {
      batch.emplace(*writer, kStagedDocs);
      ASSERT_EQ(irs::doc_limits::min(), batch->DocId());
      ASSERT_TRUE(writer->Valid());
      ASSERT_EQ(kStagedDocs, writer->Docs());
    }
    for (irs::doc_id_t i = 0; i < kStagedDocs; ++i) {
      const auto doc = i + irs::doc_limits::min();
      std::optional<irs::SegmentWriter::Batch> single;
      if (!batched) {
        single.emplace(*writer);
        ASSERT_EQ(doc, single->DocId());
        ASSERT_TRUE(writer->Valid());
      }
      const auto value = absl::StrCat(kStagedDocs - i);
      irs::tests::StoreFieldAt(*writer->Columns(), kKeyColumn, doc,
                               RawField{value});
      ASSERT_TRUE(writer->Valid());
      single.reset();
      ASSERT_LT(0u, writer->Columns()->Staged().total);
      ASSERT_LE(writer->Columns()->Staged().total, writer->MemoryActive());
    }
    batch.reset();
    ASSERT_EQ(kStagedDocs, writer->Docs());
    writer->Clear();
    ASSERT_EQ(0u, writer->MemoryActive());
  }
}

TEST_F(SegmentWriterTests, memory_index_store_sorted_field) {
  const std::vector<irs::SortKey> spec{
    {{.column = kKeyColumn, .order = duckdb::OrderType::DESCENDING}}};
  constexpr irs::doc_id_t kDocs = 100;
  const auto key_of = [](irs::doc_id_t i) {
    return absl::StrCat("key", i % 10, "-", i);
  };
  std::vector<std::string> expected;
  for (irs::doc_id_t i = 0; i < kDocs; ++i) {
    expected.push_back(key_of(i));
  }
  absl::c_sort(expected, std::greater{});
  for (const bool batched : {false, true}) {
    SCOPED_TRACE(batched);
    const auto dir = MemoryDir();
    auto writer = std::make_unique<irs::SegmentWriter>(dir.Directory(),
                                                       SortedOptions(&spec));
    ASSERT_EQ(0u, writer->MemoryActive());
    writer->Start(1);
    ASSERT_EQ(0u, writer->MemoryActive());
    std::optional<irs::SegmentWriter::Batch> batch;
    if (batched) {
      batch.emplace(*writer, kDocs);
      ASSERT_EQ(irs::doc_limits::min(), batch->DocId());
      ASSERT_TRUE(writer->Valid());
      ASSERT_EQ(kDocs, writer->Docs());
    }
    for (irs::doc_id_t i = 0; i < kDocs; ++i) {
      const auto doc = i + irs::doc_limits::min();
      std::optional<irs::SegmentWriter::Batch> single;
      if (!batched) {
        single.emplace(*writer);
        ASSERT_EQ(doc, single->DocId());
        ASSERT_TRUE(writer->Valid());
      }
      const auto value = key_of(i);
      KeyField field{value};
      ASSERT_TRUE(tests::InsertField(*writer, doc, field));
      irs::tests::StoreFieldAt(*writer->Columns(), kKeyColumn, doc,
                               RawField{value});
      ASSERT_TRUE(writer->Valid());
    }
    batch.reset();
    ASSERT_EQ(kDocs, writer->Docs());
    ASSERT_LT(0u, writer->MemoryActive());

    const auto written = writer->Flush();
    ASSERT_NE(nullptr, written.segment);
    EXPECT_EQ(nullptr, written.deleted);
    EXPECT_EQ(kDocs, written.segment->Docs());
    const auto reader = written.View();
    const auto keys = BlobValues(reader, kKeyColumn);
    ASSERT_EQ(kDocs, keys.size());
    EXPECT_TRUE(std::ranges::is_sorted(keys, std::greater{}));
    EXPECT_EQ(expected, keys);
    const auto& fed_docs = written.fed_docs;
    ASSERT_EQ(kDocs, fed_docs.size());
    for (irs::doc_id_t i = 0; i < kDocs; ++i) {
      EXPECT_EQ(key_of(i), keys[fed_docs[i] - irs::doc_limits::min()]) << i;
    }
    const auto* field = reader.Field(kKeyField);
    ASSERT_NE(nullptr, field);
    EXPECT_EQ(kDocs, field->size());
    EXPECT_EQ(kDocs, field->docs_count());
    for (irs::doc_id_t doc = 0; doc != kDocs; ++doc) {
      const auto& key = keys[doc];
      auto terms = field->iterator();
      ASSERT_TRUE(
        terms->seek(irs::ViewCast<irs::byte_type>(std::string_view{key})));
      auto postings = terms->postings(irs::IndexFeatures::None);
      irs::doc_id_t docs[irs::doc_limits::kBlockSize];
      uint32_t freqs[irs::doc_limits::kBlockSize];
      ASSERT_EQ(1u, postings->NextDocs(docs, freqs)) << key;
      EXPECT_EQ(doc + irs::doc_limits::min(), docs[0]) << key;
    }
    writer->Clear();
    ASSERT_EQ(0u, writer->MemoryActive());
  }
}

TEST_F(SegmentWriterTests, memory_store_field_sorted) {
  const std::vector<irs::SortKey> spec{{{.column = kKeyColumn}}};
  for (const bool batched : {false, true}) {
    SCOPED_TRACE(batched);
    const auto dir = MemoryDir();
    auto writer = std::make_unique<irs::SegmentWriter>(dir.Directory(),
                                                       SortedOptions(&spec));
    ASSERT_EQ(0u, writer->MemoryActive());
    writer->Start(1);
    ASSERT_EQ(0u, writer->MemoryActive());
    std::optional<irs::SegmentWriter::Batch> batch;
    if (batched) {
      batch.emplace(*writer, kStagedDocs);
      ASSERT_EQ(irs::doc_limits::min(), batch->DocId());
      ASSERT_TRUE(writer->Valid());
      ASSERT_EQ(kStagedDocs, writer->Docs());
    }
    for (irs::doc_id_t i = 0; i < kStagedDocs; ++i) {
      const auto doc = i + irs::doc_limits::min();
      std::optional<irs::SegmentWriter::Batch> single;
      if (!batched) {
        single.emplace(*writer);
        ASSERT_EQ(doc, single->DocId());
        ASSERT_TRUE(writer->Valid());
      }
      const auto key = absl::StrCat(10000 + kStagedDocs - i);
      const auto payload = absl::StrCat("payload", i);
      irs::tests::StoreFieldAt(*writer->Columns(), kKeyColumn, doc,
                               RawField{key});
      irs::tests::StoreFieldAt(*writer->Columns(), kPayloadColumn, doc,
                               RawField{payload});
      ASSERT_TRUE(writer->Valid());
    }
    batch.reset();
    ASSERT_EQ(kStagedDocs, writer->Docs());
    EXPECT_LT(0u, writer->Columns()->Staged().total);
    EXPECT_LE(writer->Columns()->Staged().total, writer->MemoryActive());

    const auto written = writer->Flush();
    ASSERT_NE(nullptr, written.segment);
    EXPECT_EQ(nullptr, written.deleted);
    EXPECT_EQ(kStagedDocs, written.segment->Docs());
    const auto reader = written.View();
    const auto keys = BlobValues(reader, kKeyColumn);
    ASSERT_EQ(kStagedDocs, keys.size());
    const auto payloads = BlobValues(reader, kPayloadColumn);
    ASSERT_EQ(kStagedDocs, payloads.size());
    for (irs::doc_id_t i = 0; i < kStagedDocs; ++i) {
      EXPECT_EQ(absl::StrCat(10001 + i), keys[i]);
      EXPECT_EQ(absl::StrCat("payload", kStagedDocs - 1 - i), payloads[i]);
    }
    writer->Clear();
    ASSERT_EQ(0u, writer->MemoryActive());
  }
}

TEST_F(SegmentWriterTests, insert_sorted_without_comparator) {
  const std::vector<irs::SortKey> spec{{{.column = kKeyColumn}}};
  constexpr irs::doc_id_t kDocs = 100;
  for (const bool sorted : {true, false}) {
    SCOPED_TRACE(sorted);
    const auto column = sorted ? kPayloadColumn : kKeyColumn;
    const auto dir = MemoryDir();
    auto writer = std::make_unique<irs::SegmentWriter>(
      dir.Directory(), SortedOptions(sorted ? &spec : nullptr));
    ASSERT_EQ(0u, writer->MemoryActive());
    writer->Start(1);
    ASSERT_EQ(0u, writer->MemoryActive());
    for (irs::doc_id_t i = 0; i < kDocs; ++i) {
      irs::SegmentWriter::Batch batch{*writer};
      ASSERT_EQ(i + irs::doc_limits::min(), batch.DocId());
      ASSERT_TRUE(writer->Valid());
      irs::tests::StoreFieldAt(*writer->Columns(), column, batch.DocId(),
                               RawField{absl::StrCat(kDocs - i)});
      ASSERT_TRUE(writer->Valid());
    }
    ASSERT_EQ(kDocs, writer->Docs());
    if (sorted) {
      ASSERT_LT(0u, writer->MemoryActive());
    } else {
      ASSERT_EQ(0u, writer->MemoryActive());
    }
    ASSERT_TRUE(writer->Remove(irs::doc_limits::min() + 7));
    const auto written = writer->Flush();
    ASSERT_NE(nullptr, written.segment);
    ASSERT_NE(nullptr, written.deleted);
    EXPECT_EQ(1u, written.deleted->Count());
    EXPECT_TRUE(written.deleted->Contains(irs::doc_limits::min() + 7));
    EXPECT_EQ(kDocs, written.segment->Docs());
    const auto reader = written.View();
    EXPECT_EQ(kDocs - 1, reader.LiveDocs());
    std::vector<std::string> expected;
    for (irs::doc_id_t i = 0; i < kDocs; ++i) {
      if (i != 7) {
        expected.push_back(absl::StrCat(kDocs - i));
      }
    }
    EXPECT_EQ(expected, BlobValues(reader, column));
    writer->Clear();
    ASSERT_EQ(0u, writer->MemoryActive());
  }
}

TEST_F(SegmentWriterTests, reorder) {
  constexpr std::string_view kNames[] = {"A", "B", "C", "D", "E"};
  const std::vector<std::vector<size_t>> cases{
    {0, 1, 2, 3, 4}, {2, 3, 1, 4, 0}, {3, 0, 4, 1, 2},
    {4, 0, 3, 2, 1}, {2, 0, 1, 4, 3},
  };
  const std::vector<irs::SortKey> spec{{{.column = kKeyColumn}}};
  for (const auto& inserted : cases) {
    for (const bool remove : {false, true}) {
      SCOPED_TRACE(
        absl::StrCat(absl::StrJoin(inserted, ","), remove ? " without D" : ""));
      const auto dir = MemoryDir();
      auto writer = std::make_unique<irs::SegmentWriter>(dir.Directory(),
                                                         SortedOptions(&spec));
      ASSERT_EQ(0u, writer->MemoryActive());
      writer->Start(1);
      ASSERT_EQ(0u, writer->MemoryActive());
      for (size_t i = 0; i != inserted.size(); ++i) {
        irs::SegmentWriter::Batch batch{*writer};
        ASSERT_EQ(irs::doc_limits::min() + i, batch.DocId());
        ASSERT_TRUE(writer->Valid());
        irs::tests::StoreFieldAt(*writer->Columns(), kKeyColumn, batch.DocId(),
                                 RawField{kNames[inserted[i]]});
        ASSERT_TRUE(writer->Valid());
      }
      ASSERT_LT(0u, writer->MemoryActive());
      if (remove) {
        const auto removed = std::ranges::find(inserted, 3) - inserted.begin();
        ASSERT_TRUE(writer->Remove(irs::doc_limits::min() +
                                   static_cast<irs::doc_id_t>(removed)));
      }

      const auto written = writer->Flush();
      ASSERT_NE(nullptr, written.segment);
      EXPECT_EQ(remove ? 1u : 0u,
                written.deleted ? written.deleted->Count() : 0u);
      EXPECT_EQ(remove, written.deleted && written.deleted->Contains(
                                             irs::doc_limits::min() + 3));
      EXPECT_EQ(5u, written.segment->Docs());
      const auto reader = written.View();
      EXPECT_EQ(remove ? 4u : 5u, reader.LiveDocs());
      std::vector<std::string> expected{"A", "B", "C", "D", "E"};
      if (remove) {
        expected.erase(expected.begin() + 3);
      }
      EXPECT_EQ(expected, BlobValues(reader, kKeyColumn));
      writer->Clear();
      ASSERT_EQ(0u, writer->MemoryActive());
    }
  }
}
