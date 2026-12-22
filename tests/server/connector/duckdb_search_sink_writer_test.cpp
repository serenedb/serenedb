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
#include <absl/base/internal/endian.h>

#include <array>
#include <iresearch/analysis/geo_tokenizer.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/bytes_utils.hpp>
#include <iresearch/utils/numeric_utils.hpp>

#include "../engine_context.h"
#include "connector/column_id.h"
#include "connector/common.h"
#include "connector/search_sink_writer.hpp"
#include "gtest/gtest.h"
#include "index_dir.hpp"

namespace {

using namespace sdb;
using namespace connector;

class DocCursor {
 public:
  DocCursor(irs::TermPostings::ptr postings, const irs::DocumentMask* mask)
    : _postings{std::move(postings)}, _mask{mask} {}

  irs::doc_id_t Next() {
    while (true) {
      if (_at == _size) {
        _size = _postings->NextDocs(_docs, nullptr);
        _at = 0;
        if (_size == 0) {
          return _doc = irs::doc_limits::kEOF;
        }
      }
      _doc = _docs[_at++];
      if (_mask == nullptr || !_mask->Contains(_doc)) {
        return _doc;
      }
    }
  }

  irs::doc_id_t Value() const noexcept { return _doc; }

 private:
  irs::TermPostings::ptr _postings;
  const irs::DocumentMask* _mask;
  irs::doc_id_t _docs[irs::doc_limits::kBlockSize];
  uint32_t _at = 0;
  uint32_t _size = 0;
  irs::doc_id_t _doc = irs::doc_limits::kInvalid;
};

irs::doc_id_t SeekPostings(DocCursor& postings, irs::doc_id_t target) {
  auto doc = postings.Value();
  while (doc < target) {
    doc = postings.Next();
  }
  return doc;
}

std::unique_ptr<DocCursor> Docs(const irs::TermReader& field,
                                const irs::PostingMeta& meta) {
  auto cursor = irs::OpenPostings(field, irs::IndexFeatures::None);
  cursor->Reset(meta, {});
  return std::make_unique<DocCursor>(std::move(cursor), nullptr);
}

std::unique_ptr<DocCursor> MaskPostings(const irs::SegmentView& segment,
                                        const irs::TermReader& field,
                                        const irs::PostingMeta& meta) {
  auto cursor = irs::OpenPostings(field, irs::IndexFeatures::None);
  cursor->Reset(meta, {});
  return std::make_unique<DocCursor>(std::move(cursor), segment.Deleted());
}

constexpr irs::field_id kPKFieldId = connector::kGeneratedPKId;

// Process-wide DuckDB instance, owned by irs::Runtime. tests_main
// brings it up before RUN_ALL_TESTS and tears it down before main returns,
// so the lifetime envelope strictly covers every test body.
duckdb::DatabaseInstance& TestDb() { return ::irs::Runtime::Get().Db(); }

// Builds a flat-storage Vector of typed `T` from a list of values; all rows
// are valid (no nulls).
template<typename T>
duckdb::Vector MakeNumericVector(duckdb::LogicalType type,
                                 std::initializer_list<T> values) {
  duckdb::Vector vec{type, static_cast<duckdb::idx_t>(values.size())};
  duckdb::FlatVector::ValidityMutable(vec).SetAllValid(values.size());
  auto* data = duckdb::FlatVector::GetDataMutable<T>(vec);
  size_t i = 0;
  for (auto v : values) {
    data[i++] = v;
  }
  return vec;
}

// Flat VARCHAR Vector. Strings are heap-allocated inside the Vector's string
// auxiliary buffer; the returned Vector owns the storage.
duckdb::Vector MakeVarcharVector(
  std::initializer_list<std::string_view> values) {
  duckdb::Vector vec{duckdb::LogicalType::VARCHAR,
                     static_cast<duckdb::idx_t>(values.size())};
  duckdb::FlatVector::ValidityMutable(vec).SetAllValid(values.size());
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  size_t i = 0;
  for (auto v : values) {
    data[i++] = duckdb::StringVector::AddStringOrBlob(vec, v.data(), v.size());
  }
  return vec;
}

// Flat VARCHAR Vector where some rows are NULL. `validity[i]==false` marks
// row i as NULL; `values[i]` is ignored for those rows.
duckdb::Vector MakeNullableVarcharVector(
  std::initializer_list<std::string_view> values,
  std::initializer_list<bool> validity) {
  EXPECT_EQ(values.size(), validity.size());
  duckdb::Vector vec{duckdb::LogicalType::VARCHAR,
                     static_cast<duckdb::idx_t>(values.size())};
  auto& v = duckdb::FlatVector::ValidityMutable(vec);
  v.SetAllValid(values.size());
  auto* data = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  size_t i = 0;
  auto vit = validity.begin();
  for (auto val : values) {
    if (*vit) {
      data[i] =
        duckdb::StringVector::AddStringOrBlob(vec, val.data(), val.size());
    } else {
      v.SetInvalid(i);
    }
    ++i;
    ++vit;
  }
  return vec;
}

// SQLNULL-typed Vector: every row is null. Sink unconditionally treats
// SQLNULL columns as null, but we still mark the validity bits so the
// have_nulls path reads as expected.
duckdb::Vector MakeSqlNullVector(duckdb::idx_t count) {
  duckdb::Vector vec{duckdb::LogicalType::SQLNULL, count};
  auto& v = duckdb::FlatVector::ValidityMutable(vec);
  v.SetAllValid(count);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    v.SetInvalid(i);
  }
  return vec;
}

class DuckDBSearchSinkWriterTest : public ::testing::Test {
 public:
  static catalog::ColumnTokenizer AnalyzerProvider(irs::field_id) {
    static auto gKeywordTokenizer = std::make_shared<catalog::Tokenizer>(
      search::Features{}, irs::analysis::TokenizerOptions{
                            .config = irs::KeywordTokenizer::Options{}});
    auto& context = sdb::test::EngineContext();
    auto tokenizer = irs::analysis::TokenizerPool::Acquire(
      gKeywordTokenizer->Bind(context, duckdb::LogicalType::VARCHAR), context);
    return {.analyzer = std::move(tokenizer),
            .features = irs::IndexFeatures::None};
  }

 protected:
  ::tests::IndexDir _dir{TestDb(), "memory://sink_writer"};
};

TEST(TokenizerPoolTest, AGeoLeaseKeepsTheInputItWasBoundFor) {
  auto dict = std::make_shared<catalog::Tokenizer>(
    search::Features{},
    irs::analysis::TokenizerOptions{
      .config = irs::analysis::GeoJsonTokenizer::Options{}});

  constexpr std::string_view kPoint =
    R"({"type":"Point","coordinates":[37.6156,55.7522]})";

  struct CountingConsumer final : irs::TokenConsumer {
    size_t count = 0;
    void Consume(irs::TokenBatch& batch, irs::DocRuns) final {
      count += batch.count;
    }
  };

  const auto fill = [&](irs::analysis::Tokenizer& a) {
    CountingConsumer consumer;
    irs::TokenSink writer;
    writer.Bind(consumer, nullptr);
    const bool ok = a.Fill(
      duckdb::string_t{kPoint.data(), static_cast<uint32_t>(kPoint.size())},
      writer, {irs::TokenLayout::TermsPos});
    writer.Finish();
    return ok && consumer.count > 0;
  };

  auto& context = sdb::test::EngineContext();
  const auto geometry = dict->Bind(context, duckdb::LogicalType::GEOMETRY());
  auto wkb = irs::analysis::TokenizerPool::Acquire(geometry, context);
  auto* wkb_instance = wkb.get();
  ASSERT_FALSE(fill(*wkb));
  wkb.reset();

  auto text = irs::analysis::TokenizerPool::Acquire(
    dict->Bind(context, duckdb::LogicalType::VARCHAR), context);
  ASSERT_NE(wkb_instance, text.get());
  ASSERT_TRUE(fill(*text));
  text.reset();

  auto again = irs::analysis::TokenizerPool::Acquire(geometry, context);
  ASSERT_EQ(wkb_instance, again.get());
  ASSERT_FALSE(fill(*again));
}

TEST_F(DuckDBSearchSinkWriterTest, InsertDeleteMultipleColumns) {
  auto trx = _dir.Session();
  const std::vector<connector::ColumnId> col_id{
    connector::ColumnId{1}, connector::ColumnId{2}, connector::ColumnId{3},
    connector::ColumnId{4}, connector::ColumnId{5}};
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider, col_id};

  // Indexed term values per row (per column).
  const std::vector<std::string_view> string_values{
    std::string_view{"rrr", 3}, std::string_view{"", 0},
    std::string_view{"abcdef", 6}, std::string_view{"\x0", 1}};
  const std::vector<int32_t> int_values{0, 1, 2, 3};
  const std::vector<bool> bool_values{false, true, true, false};
  const std::vector<float> float_values{5.f, 6.f, 7.f, 8.f};
  const std::vector<int64_t> bigint_values{9, 10, 11, 12};

  // First batch: rows 0 and 1
  auto pk_vec1 =
    MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {1, 2});
  sink.Init(2, &pk_vec1);
  {
    auto vec = MakeNumericVector<int32_t>(duckdb::LogicalType::INTEGER,
                                          {int_values[0], int_values[1]});
    sink.SwitchColumn(ColumnDescriptor{col_id[0], duckdb::LogicalType::INTEGER},
                      vec, 2);
  }
  {
    auto vec = MakeVarcharVector({string_values[0], string_values[1]});
    sink.SwitchColumn(ColumnDescriptor{col_id[1], duckdb::LogicalType::VARCHAR},
                      vec, 2);
  }
  {
    auto vec = MakeNumericVector<bool>(duckdb::LogicalType::BOOLEAN,
                                       {bool_values[0], bool_values[1]});
    sink.SwitchColumn(ColumnDescriptor{col_id[2], duckdb::LogicalType::BOOLEAN},
                      vec, 2);
  }
  {
    auto vec = MakeNumericVector<float>(duckdb::LogicalType::FLOAT,
                                        {float_values[0], float_values[1]});
    sink.SwitchColumn(ColumnDescriptor{col_id[3], duckdb::LogicalType::FLOAT},
                      vec, 2);
  }
  {
    auto vec = MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT,
                                          {bigint_values[0], bigint_values[1]});
    sink.SwitchColumn(ColumnDescriptor{col_id[4], duckdb::LogicalType::BIGINT},
                      vec, 2);
  }
  sink.Finish();

  // Second batch: rows 2 and 3 - reusing the same sink (tests document reset)
  auto pk_vec2 =
    MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {3, 4});
  sink.Init(2, &pk_vec2);
  {
    auto vec = MakeNumericVector<int32_t>(duckdb::LogicalType::INTEGER,
                                          {int_values[2], int_values[3]});
    sink.SwitchColumn(ColumnDescriptor{col_id[0], duckdb::LogicalType::INTEGER},
                      vec, 2);
  }
  {
    auto vec = MakeVarcharVector({string_values[2], string_values[3]});
    sink.SwitchColumn(ColumnDescriptor{col_id[1], duckdb::LogicalType::VARCHAR},
                      vec, 2);
  }
  {
    auto vec = MakeNumericVector<bool>(duckdb::LogicalType::BOOLEAN,
                                       {bool_values[2], bool_values[3]});
    sink.SwitchColumn(ColumnDescriptor{col_id[2], duckdb::LogicalType::BOOLEAN},
                      vec, 2);
  }
  {
    auto vec = MakeNumericVector<float>(duckdb::LogicalType::FLOAT,
                                        {float_values[2], float_values[3]});
    sink.SwitchColumn(ColumnDescriptor{col_id[3], duckdb::LogicalType::FLOAT},
                      vec, 2);
  }
  {
    auto vec = MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT,
                                          {bigint_values[2], bigint_values[3]});
    sink.SwitchColumn(ColumnDescriptor{col_id[4], duckdb::LogicalType::BIGINT},
                      vec, 2);
  }
  sink.Finish();
  _dir.Commit(trx);

  auto validate_row = [](const irs::SegmentView& segment, int64_t pk,
                         int32_t col1, std::string_view col2, bool col3,
                         float col4, int64_t col5) {
    const auto* cs_reader = &segment.Base().Reader();
    ASSERT_NE(nullptr, cs_reader);
    const auto* pk_column = cs_reader->Column(kPKFieldId);
    ASSERT_NE(nullptr, pk_column);
    irs::ReadContext pk_ctx{*cs_reader};
    auto read_pk_at = [&](uint64_t row) -> int64_t {
      auto pk_state = pk_column->InitScan(pk_ctx);
      duckdb::Vector out(duckdb::LogicalType::BIGINT, 1);
      const std::array<uint64_t, 1> rows{row};
      irs::column_internal::GatherRows(*pk_column, pk_state, rows, out, 0);
      return duckdb::FlatVector::GetData<int64_t>(out)[0];
    };
    constexpr auto kNumeric = irs::NumericLayout::kNumbers;
    auto int32_terms = segment.Field(connector::ColumnId{1}, kNumeric);
    ASSERT_NE(nullptr, int32_terms);
    auto varchar_terms = segment.Field(connector::ColumnId{2});
    ASSERT_NE(nullptr, varchar_terms);
    auto bool_terms =
      segment.Field(connector::ColumnId{3},
                    col3 ? irs::BoolLayout::kTrue : irs::BoolLayout::kFalse);
    ASSERT_NE(nullptr, bool_terms);
    auto real_terms = segment.Field(connector::ColumnId{4}, kNumeric);
    ASSERT_NE(nullptr, real_terms);
    auto big_terms = segment.Field(connector::ColumnId{5}, kNumeric);
    ASSERT_NE(nullptr, big_terms);

    irs::byte_type num_buf[irs::numeric_utils::kNumericTermMaxSize];
    SCOPED_TRACE(absl::StrCat("validating pk=", pk));
    auto varchar_term_itr = varchar_terms->iterator();
    ASSERT_TRUE(varchar_term_itr->seek(irs::ViewCast<irs::byte_type>(col2)));
    auto varchar_postings =
      MaskPostings(segment, *varchar_terms, varchar_term_itr->cookie());
    auto int32_term_itr = int32_terms->iterator();
    ASSERT_TRUE(int32_term_itr->seek(
      irs::numeric_utils::EncodeNumericTerm(num_buf, col1)));
    auto int32_postings =
      MaskPostings(segment, *int32_terms, int32_term_itr->cookie());
    auto real_term_itr = real_terms->iterator();
    ASSERT_TRUE(real_term_itr->seek(
      irs::numeric_utils::EncodeNumericTerm(num_buf, col4)));
    auto real_postings =
      MaskPostings(segment, *real_terms, real_term_itr->cookie());
    auto big_term_itr = big_terms->iterator();
    ASSERT_TRUE(
      big_term_itr->seek(irs::numeric_utils::EncodeNumericTerm(num_buf, col5)));
    auto big_postings =
      MaskPostings(segment, *big_terms, big_term_itr->cookie());
    auto bool_term_itr = bool_terms->iterator();
    ASSERT_TRUE(bool_term_itr->seek(irs::kSlotTerm));
    auto bool_postings =
      MaskPostings(segment, *bool_terms, bool_term_itr->cookie());
    ASSERT_TRUE(!irs::doc_limits::eof(int32_postings->Next()));
    ASSERT_TRUE(!irs::doc_limits::eof(varchar_postings->Next()));
    ASSERT_TRUE(!irs::doc_limits::eof(real_postings->Next()));
    ASSERT_TRUE(!irs::doc_limits::eof(big_postings->Next()));
    ASSERT_EQ(big_postings->Value(), varchar_postings->Value());
    ASSERT_EQ(real_postings->Value(), varchar_postings->Value());
    ASSERT_EQ(int32_postings->Value(), varchar_postings->Value());
    // Bools are not unique in each row so checking with seek that our row has
    // expected value
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*bool_postings, int32_postings->Value())));
    ASSERT_EQ(int32_postings->Value(), bool_postings->Value());
    ASSERT_EQ(pk, read_pk_at(varchar_postings->Value()));
    ASSERT_FALSE(!irs::doc_limits::eof(varchar_postings->Next()));
    ASSERT_FALSE(!irs::doc_limits::eof(int32_postings->Next()));
    ASSERT_FALSE(!irs::doc_limits::eof(real_postings->Next()));
    ASSERT_FALSE(!irs::doc_limits::eof(big_postings->Next()));
  };
  {
    auto reader = _dir.Read();
    ASSERT_EQ(1, reader.size());
    ASSERT_EQ(4, reader.Docs());
    ASSERT_EQ(4, reader.LiveDocs());

    validate_row(reader[0], 1, int_values[0], string_values[0], bool_values[0],
                 float_values[0], bigint_values[0]);
    validate_row(reader[0], 2, int_values[1], string_values[1], bool_values[1],
                 float_values[1], bigint_values[1]);
    validate_row(reader[0], 3, int_values[2], string_values[2], bool_values[2],
                 float_values[2], bigint_values[2]);
    validate_row(reader[0], 4, int_values[3], string_values[3], bool_values[3],
                 float_values[3], bigint_values[3]);
  }

  {
    const auto snapshot = _dir.Read();
    ASSERT_EQ(1, snapshot.size());
    irs::DocRemovalBuilder removal;
    removal.Add(0, 1);
    removal.Add(0, 3);
    _dir.Remove(*std::move(removal).Finish(snapshot));
  }

  {
    auto reader = _dir.Read();
    ASSERT_EQ(1, reader.size());
    ASSERT_EQ(4, reader.Docs());
    ASSERT_EQ(2, reader.LiveDocs());

    validate_row(reader[0], 1, int_values[0], string_values[0], bool_values[0],
                 float_values[0], bigint_values[0]);
    validate_row(reader[0], 3, int_values[2], string_values[2], bool_values[2],
                 float_values[2], bigint_values[2]);
  }
}

TEST_F(DuckDBSearchSinkWriterTest, InsertNullsColumns) {
  auto trx = _dir.Session();

  const std::vector<connector::ColumnId> col_id{connector::ColumnId{1},
                                                connector::ColumnId{2}};

  const std::vector<std::string_view> string_data{std::string_view{"foo", 3},
                                                  std::string_view{"bar", 3}};

  catalog::InvertedIndexField varchar_entry;
  catalog::InvertedIndexField unknown_entry;
  EntryInfoProvider entry_provider =
    [varchar_field = col_id[0], unknown_field = col_id[1], &varchar_entry,
     &unknown_entry](irs::field_id id) -> const catalog::InvertedIndexField* {
    if (id == varchar_field) {
      return &varchar_entry;
    }
    if (id == unknown_field) {
      return &unknown_entry;
    }
    return nullptr;
  };

  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider, col_id,
                                    std::move(entry_provider)};
  auto pk_vec =
    MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {1, 2, 3, 4});
  sink.Init(4, &pk_vec);

  {
    // Row pattern: foo, NULL, bar, NULL.
    auto vec = MakeNullableVarcharVector(
      {string_data[0], std::string_view{}, string_data[1], std::string_view{}},
      {true, false, true, false});
    sink.SwitchColumn(ColumnDescriptor{col_id[0], duckdb::LogicalType::VARCHAR},
                      vec, 4);
  }
  {
    // SQLNULL column: all 4 rows null.
    auto vec = MakeSqlNullVector(4);
    sink.SwitchColumn(ColumnDescriptor{col_id[1], duckdb::LogicalType::SQLNULL},
                      vec, 4);
  }
  sink.Finish();
  _dir.Commit(trx);

  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  ASSERT_EQ(4, reader.Docs());
  ASSERT_EQ(4, reader.LiveDocs());
  auto& segment = reader[0];
  const auto* cs_reader = &segment.Base().Reader();
  ASSERT_NE(nullptr, cs_reader);
  const auto* pk_column = cs_reader->Column(kPKFieldId);
  ASSERT_NE(nullptr, pk_column);
  irs::ReadContext pk_ctx{*cs_reader};
  auto read_pk_at = [&](uint64_t row) -> int64_t {
    auto pk_state = pk_column->InitScan(pk_ctx);
    duckdb::Vector out(duckdb::LogicalType::BIGINT, 1);
    const std::array<uint64_t, 1> rows{row};
    irs::column_internal::GatherRows(*pk_column, pk_state, rows, out, 0);
    return duckdb::FlatVector::GetData<int64_t>(out)[0];
  };
  auto find_doc_for_pk = [&](int64_t target) -> irs::doc_id_t {
    const uint64_t rows = pk_column->RowCount();
    for (uint64_t row = 0; row < rows; ++row) {
      const irs::doc_id_t doc = row;
      if (read_pk_at(doc) == target) {
        return doc;
      }
    }
    return irs::doc_limits::kInvalid;
  };
  auto varchar_terms = segment.Field(connector::ColumnId{1});
  ASSERT_NE(nullptr, varchar_terms);
  constexpr auto kNull = irs::StringLayout::kNulls;
  auto varchar_nulls = segment.Field(connector::ColumnId{1}, kNull);
  ASSERT_NE(nullptr, varchar_nulls);
  auto unknown_terms = segment.Field(connector::ColumnId{2}, kNull);
  ASSERT_NE(nullptr, unknown_terms);
  // SQLNULL kind: no value terms, only the SQL NULL slot.
  ASSERT_EQ(nullptr, segment.Field(connector::ColumnId{2}));

  // Row 1   foo, NULL
  {
    auto varchar_terms_itr = varchar_terms->iterator();
    ASSERT_NE(nullptr, varchar_terms_itr);
    ASSERT_TRUE(
      varchar_terms_itr->seek(irs::ViewCast<irs::byte_type>(string_data[0])));
    // We have some nulls so term should be present
    auto varchar_nulls_itr = varchar_nulls->iterator();
    ASSERT_TRUE(varchar_nulls_itr->next());
    auto varchar_postings = Docs(*varchar_terms, varchar_terms_itr->cookie());
    ASSERT_TRUE(!irs::doc_limits::eof(varchar_postings->Next()));
    ASSERT_EQ(1, read_pk_at(varchar_postings->Value()));
    auto varchar_nulls_postings =
      Docs(*varchar_nulls, varchar_nulls_itr->cookie());
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*varchar_nulls_postings, varchar_postings->Value())));
    // NULL is not in this row
    ASSERT_NE(varchar_nulls_postings->Value(), varchar_postings->Value());
    auto unknown_terms_itr = unknown_terms->iterator();
    ASSERT_TRUE(unknown_terms_itr->next());
    auto unknown_postings = Docs(*unknown_terms, unknown_terms_itr->cookie());
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*unknown_postings, varchar_postings->Value())));
    ASSERT_EQ(varchar_postings->Value(), unknown_postings->Value());
    ASSERT_FALSE(!irs::doc_limits::eof(varchar_postings->Next()));
  }
  // Row 2  NULL, NULL
  {
    // Find expected PK so we know document id for this row
    irs::doc_id_t row_doc_id = find_doc_for_pk(2);
    ASSERT_TRUE(irs::doc_limits::valid(row_doc_id));
    // We have some nulls so term should be present
    auto varchar_nulls_itr = varchar_nulls->iterator();
    ASSERT_TRUE(varchar_nulls_itr->next());
    auto varchar_nulls_postings =
      Docs(*varchar_nulls, varchar_nulls_itr->cookie());
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*varchar_nulls_postings, row_doc_id)));
    ASSERT_EQ(varchar_nulls_postings->Value(), row_doc_id);
    auto unknown_terms_itr = unknown_terms->iterator();
    ASSERT_TRUE(unknown_terms_itr->next());
    auto unknown_postings = Docs(*unknown_terms, unknown_terms_itr->cookie());
    ASSERT_TRUE(
      irs::doc_limits::valid(SeekPostings(*unknown_postings, row_doc_id)));
    ASSERT_EQ(unknown_postings->Value(), row_doc_id);
  }
  // Row 3 bar, null
  {
    auto varchar_terms_itr = varchar_terms->iterator();
    ASSERT_NE(nullptr, varchar_terms_itr);
    ASSERT_TRUE(
      varchar_terms_itr->seek(irs::ViewCast<irs::byte_type>(string_data[1])));
    // We have some nulls so term should be present
    auto varchar_nulls_itr = varchar_nulls->iterator();
    ASSERT_TRUE(varchar_nulls_itr->next());
    auto varchar_postings = Docs(*varchar_terms, varchar_terms_itr->cookie());
    ASSERT_TRUE(!irs::doc_limits::eof(varchar_postings->Next()));
    ASSERT_EQ(3, read_pk_at(varchar_postings->Value()));
    auto varchar_nulls_postings =
      Docs(*varchar_nulls, varchar_nulls_itr->cookie());
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*varchar_nulls_postings, varchar_postings->Value())));
    // NULL is not in this row
    ASSERT_NE(varchar_nulls_postings->Value(), varchar_postings->Value());
    auto unknown_terms_itr = unknown_terms->iterator();
    ASSERT_TRUE(unknown_terms_itr->next());
    auto unknown_postings = Docs(*unknown_terms, unknown_terms_itr->cookie());
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*unknown_postings, varchar_postings->Value())));
    ASSERT_EQ(varchar_postings->Value(), unknown_postings->Value());
    ASSERT_FALSE(!irs::doc_limits::eof(varchar_postings->Next()));
  }
  // Row 4 NULL, NULL
  {
    // Find expected PK so we know document id for this row
    irs::doc_id_t row_doc_id = find_doc_for_pk(4);
    ASSERT_TRUE(irs::doc_limits::valid(row_doc_id));
    // We have some nulls so term should be present
    auto varchar_nulls_itr = varchar_nulls->iterator();
    ASSERT_TRUE(varchar_nulls_itr->next());
    auto varchar_nulls_postings =
      Docs(*varchar_nulls, varchar_nulls_itr->cookie());
    ASSERT_TRUE(irs::doc_limits::valid(
      SeekPostings(*varchar_nulls_postings, row_doc_id)));
    ASSERT_EQ(varchar_nulls_postings->Value(), row_doc_id);
    auto unknown_terms_itr = unknown_terms->iterator();
    ASSERT_TRUE(unknown_terms_itr->next());
    auto unknown_postings = Docs(*unknown_terms, unknown_terms_itr->cookie());
    ASSERT_TRUE(
      irs::doc_limits::valid(SeekPostings(*unknown_postings, row_doc_id)));
    ASSERT_EQ(unknown_postings->Value(), row_doc_id);
  }
}

TEST_F(DuckDBSearchSinkWriterTest, InsertListNullRowsApartFromNullElements) {
  auto trx = _dir.Session();

  const connector::ColumnId col_id{1};
  catalog::InvertedIndexField list_entry;
  EntryInfoProvider entry_provider =
    [&](irs::field_id id) -> const catalog::InvertedIndexField* {
    return id == col_id ? &list_entry : nullptr;
  };
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider,
                                    std::vector<connector::ColumnId>{col_id},
                                    std::move(entry_provider)};
  auto pk_vec =
    MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {1, 2, 3, 4});
  sink.Init(4, &pk_vec);

  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR);
  const duckdb::Value null_element{duckdb::LogicalType::VARCHAR};
  duckdb::Vector vec{type, 4};
  vec.SetValue(
    0, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR, {duckdb::Value{"a"}}));
  vec.SetValue(1, duckdb::Value{type});
  vec.SetValue(2, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR,
                                      {duckdb::Value{"b"}, null_element}));
  vec.SetValue(3, duckdb::Value::LIST(duckdb::LogicalType::VARCHAR,
                                      {null_element, null_element}));
  sink.SwitchColumn(ColumnDescriptor{col_id, type}, vec, 4);
  sink.Finish();
  _dir.Commit(trx);

  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  const auto* pk_column = segment.Base().Reader().Column(kPKFieldId);
  ASSERT_NE(nullptr, pk_column);
  irs::ReadContext pk_ctx{segment.Base().Reader()};
  const auto pks_of = [&](irs::DictRef member, std::string_view term) {
    std::vector<int64_t> pks;
    const auto* dict = segment.Field(col_id, member);
    if (!dict) {
      return pks;
    }
    auto it = dict->iterator();
    if (term.empty() ? !it->next()
                     : !it->seek(irs::ViewCast<irs::byte_type>(term))) {
      return pks;
    }
    auto docs = Docs(*dict, it->cookie());
    for (auto doc = docs->Next(); !irs::doc_limits::eof(doc);
         doc = docs->Next()) {
      auto pk_state = pk_column->InitScan(pk_ctx);
      duckdb::Vector out(duckdb::LogicalType::BIGINT, 1);
      const std::array<uint64_t, 1> rows{static_cast<uint32_t>(doc)};
      irs::column_internal::GatherRows(*pk_column, pk_state, rows, out, 0);
      pks.push_back(duckdb::FlatVector::GetData<int64_t>(out)[0]);
    }
    absl::c_sort(pks);
    return pks;
  };
  EXPECT_EQ(irs::DictLayout::StringList,
            segment.Fields(col_id).front()->meta().dict.layout);
  EXPECT_EQ((std::vector<int64_t>{1}),
            pks_of(irs::StringListLayout::kStrings, "a"));
  EXPECT_EQ((std::vector<int64_t>{3}),
            pks_of(irs::StringListLayout::kStrings, "b"));
  EXPECT_EQ((std::vector<int64_t>{2}),
            pks_of(irs::StringListLayout::kNulls, {}));
  EXPECT_EQ((std::vector<int64_t>{3, 4}),
            pks_of(irs::StringListLayout::kNullElements, {}));
}

TEST_F(DuckDBSearchSinkWriterTest, InsertJsonListLeavesInTheirMembers) {
  auto trx = _dir.Session();

  const connector::ColumnId col_id{1};
  catalog::InvertedIndexField list_entry;
  list_entry.text_dictionary = 1;
  EntryInfoProvider entry_provider =
    [&](irs::field_id id) -> const catalog::InvertedIndexField* {
    return id == col_id ? &list_entry : nullptr;
  };
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider,
                                    std::vector<connector::ColumnId>{col_id},
                                    std::move(entry_provider)};
  auto pk_vec =
    MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {1, 2, 3, 4, 5});
  sink.Init(5, &pk_vec);

  const auto json = duckdb::LogicalType::JSON();
  const auto type = duckdb::LogicalType::LIST(json);
  const auto element = [&](std::string_view value) {
    return duckdb::Value{std::string{value}}.DefaultCastAs(json);
  };
  duckdb::Vector vec{type, 5};
  vec.SetValue(0, duckdb::Value::LIST(
                    json, {element(R"("a")"), element("1"), element("true")}));
  vec.SetValue(1, duckdb::Value{type});
  vec.SetValue(2, duckdb::Value::LIST(json, {element(R"("b")"), element("null"),
                                             duckdb::Value{json}}));
  vec.SetValue(3, duckdb::Value::LIST(json, {element("false"), element("2.5"),
                                             element(R"("a")")}));
  vec.SetValue(4, duckdb::Value::LIST(
                    json, {element(R"("2.5")"), element(R"("yes")"),
                           element(R"("F")"), element(R"("10 apples")")}));
  sink.SwitchColumn(ColumnDescriptor{col_id, type}, vec, 5);
  sink.Finish();
  _dir.Commit(trx);

  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  const auto* pk_column = segment.Base().Reader().Column(kPKFieldId);
  ASSERT_NE(nullptr, pk_column);
  irs::ReadContext pk_ctx{segment.Base().Reader()};
  const auto pks_of = [&](irs::DictRef member, irs::bytes_view term) {
    std::vector<int64_t> pks;
    const auto* dict = segment.Field(col_id, member);
    if (!dict) {
      return pks;
    }
    auto it = dict->iterator();
    if (term.empty() ? !it->next() : !it->seek(term)) {
      return pks;
    }
    auto docs = Docs(*dict, it->cookie());
    for (auto doc = docs->Next(); !irs::doc_limits::eof(doc);
         doc = docs->Next()) {
      auto pk_state = pk_column->InitScan(pk_ctx);
      duckdb::Vector out(duckdb::LogicalType::BIGINT, 1);
      const std::array<uint64_t, 1> rows{static_cast<uint32_t>(doc)};
      irs::column_internal::GatherRows(*pk_column, pk_state, rows, out, 0);
      pks.push_back(duckdb::FlatVector::GetData<int64_t>(out)[0]);
    }
    absl::c_sort(pks);
    return pks;
  };
  const auto text = [](std::string_view value) {
    return irs::ViewCast<irs::byte_type>(value);
  };
  irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
  const auto number = [&](double value) {
    return irs::numeric_utils::EncodeNumericTerm(buf, value);
  };
  EXPECT_EQ(irs::DictLayout::JsonList,
            segment.Fields(col_id).front()->meta().dict.layout);
  EXPECT_EQ((std::vector<int64_t>{1, 4}),
            pks_of(irs::JsonListLayout::kStrings, text("a")));
  EXPECT_EQ((std::vector<int64_t>{3}),
            pks_of(irs::JsonListLayout::kStrings, text("b")));
  EXPECT_EQ((std::vector<int64_t>{1}),
            pks_of(irs::JsonListLayout::kNumbers, number(1)));
  EXPECT_EQ((std::vector<int64_t>{4}),
            pks_of(irs::JsonListLayout::kNumbers, number(2.5)));
  EXPECT_EQ((std::vector<int64_t>{1}), pks_of(irs::JsonListLayout::kTrue, {}));
  EXPECT_EQ((std::vector<int64_t>{4}), pks_of(irs::JsonListLayout::kFalse, {}));
  EXPECT_EQ((std::vector<int64_t>{3}),
            pks_of(irs::JsonListLayout::kJsonNulls, {}));
  EXPECT_EQ((std::vector<int64_t>{2}), pks_of(irs::JsonListLayout::kNulls, {}));
  EXPECT_EQ((std::vector<int64_t>{3}),
            pks_of(irs::JsonListLayout::kNullElements, {}));
  EXPECT_EQ((std::vector<int64_t>{5}),
            pks_of(irs::JsonListLayout::kStrings, text("2.5")));
  EXPECT_EQ(
    (std::vector<int64_t>{5}),
    pks_of(irs::JsonListLayout::Of(irs::DictMember::TextNumbers), number(2.5)));
  EXPECT_EQ((std::vector<int64_t>{5}),
            pks_of(irs::JsonListLayout::Of(irs::DictMember::TextTrue), {}));
  EXPECT_EQ((std::vector<int64_t>{5}),
            pks_of(irs::JsonListLayout::Of(irs::DictMember::TextFalse), {}));
}

TEST_F(DuckDBSearchSinkWriterTest, InsertJsonPathsBesideBlankText) {
  auto trx = _dir.Session();
  const connector::ColumnId col_id{1};
  catalog::InvertedIndexField entry;
  entry.text_dictionary = 1;
  EntryInfoProvider entry_provider =
    [&](irs::field_id id) -> const catalog::InvertedIndexField* {
    return id == col_id ? &entry : nullptr;
  };
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider,
                                    std::vector<connector::ColumnId>{col_id},
                                    std::move(entry_provider)};
  auto pk_vec =
    MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {1, 2, 3, 4});
  sink.Init(4, &pk_vec);

  const auto json = duckdb::LogicalType::JSON();
  duckdb::Vector vec{json, 4};
  auto* const texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  texts[0] = duckdb::string_t{""};
  texts[1] = duckdb::string_t{" \n"};
  texts[2] = duckdb::string_t{R"( {"a": "x"})"};
  texts[3] = duckdb::string_t{R"("x")"};
  sink.SwitchColumn(ColumnDescriptor{col_id, json}, vec, 4);
  sink.Finish();
  _dir.Commit(trx);

  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  irs::bstring path;
  irs::AppendKeyStep(path, "a");
  const auto docs_of = [&](irs::field_id field) {
    std::vector<irs::doc_id_t> docs;
    const auto* dict = segment.Field(field, irs::JsonLayout::kStrings);
    if (!dict) {
      return docs;
    }
    dict->ReadDocs(irs::ViewCast<irs::byte_type>(std::string_view{"x"}),
                   [&](irs::doc_id_t doc) {
                     docs.push_back(doc);
                     return true;
                   });
    return docs;
  };
  EXPECT_EQ((std::vector<irs::doc_id_t>{2}),
            docs_of(segment.Base().PathField(col_id, path)));
  EXPECT_EQ((std::vector<irs::doc_id_t>{3}), docs_of(col_id));
}

TEST_F(DuckDBSearchSinkWriterTest, InsertJsonPathsKeepsTheRowsOfEachPath) {
  auto trx = _dir.Session();
  const connector::ColumnId col_id{1};
  catalog::InvertedIndexField entry;
  entry.text_dictionary = 1;
  EntryInfoProvider entry_provider =
    [&](irs::field_id id) -> const catalog::InvertedIndexField* {
    return id == col_id ? &entry : nullptr;
  };
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider,
                                    std::vector<connector::ColumnId>{col_id},
                                    std::move(entry_provider)};
  const std::array<std::string_view, 8> documents{
    R"({"sku": "a"})",
    R"({"sku": null, "price": 5})",
    R"({"sku": {}})",
    R"({"sku": []})",
    R"({"sku": {"code": "a"}})",
    R"({"sku": ["a", {"code": "a"}]})",
    R"([{"sku": "a"}])",
    R"("a")",
  };
  auto pk_vec = MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT,
                                           {1, 2, 3, 4, 5, 6, 7, 8});
  sink.Init(documents.size(), &pk_vec);
  const auto json = duckdb::LogicalType::JSON();
  duckdb::Vector vec{json, documents.size()};
  auto* const texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  for (size_t i = 0; i != documents.size(); ++i) {
    texts[i] = duckdb::string_t{documents[i]};
  }
  sink.SwitchColumn(ColumnDescriptor{col_id, json}, vec, documents.size());
  sink.Finish();
  _dir.Commit(trx);

  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  using Rows = std::vector<irs::doc_id_t>;
  const auto rows_of = [&](irs::bytes_view path) {
    Rows rows;
    const auto field = segment.Base().PathField(col_id, path);
    EXPECT_TRUE(irs::field_limits::valid(field));
    if (const auto* dict = segment.Field(field, irs::JsonLayout::kPresent)) {
      dict->ReadDocs(irs::kSlotTerm, [&](irs::doc_id_t doc) {
        rows.push_back(doc);
        return true;
      });
    }
    return rows;
  };
  irs::bstring sku;
  irs::AppendKeyStep(sku, "sku");
  auto code = sku;
  irs::AppendKeyStep(code, "code");
  auto elements = sku;
  irs::AppendArrayStep(elements);
  irs::bstring price;
  irs::AppendKeyStep(price, "price");
  EXPECT_EQ((Rows{0, 1, 2, 3, 4, 5}), rows_of(sku));
  EXPECT_EQ((Rows{4}), rows_of(code));
  EXPECT_EQ((Rows{1}), rows_of(price));
  EXPECT_EQ(Rows{}, rows_of(elements));
  EXPECT_EQ(nullptr, segment.Field(col_id, irs::JsonLayout::kPresent));
}

TEST_F(DuckDBSearchSinkWriterTest, InsertJsonPathsKeepsWhatAStringCastsTo) {
  auto trx = _dir.Session();
  const connector::ColumnId col_id{1};
  catalog::InvertedIndexField entry;
  entry.text_dictionary = 1;
  EntryInfoProvider entry_provider =
    [&](irs::field_id id) -> const catalog::InvertedIndexField* {
    return id == col_id ? &entry : nullptr;
  };
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider,
                                    std::vector<connector::ColumnId>{col_id},
                                    std::move(entry_provider)};
  const std::array<std::string_view, 10> documents{
    R"({"v": "15", "w": "apple"})",
    R"({"v": 15, "w": "infinite"})",
    R"({"v": "yes"})",
    R"({"v": "false"})",
    R"({"v": "15 apples"})",
    R"({"v": true})",
    R"({"v": "1.5e1"})",
    R"("15")",
    R"("no")",
    R"({"v": 18446744073709551616})",
  };
  auto pk_vec = MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT,
                                           {1, 2, 3, 4, 5, 6, 7, 8, 9, 10});
  sink.Init(documents.size(), &pk_vec);
  const auto json = duckdb::LogicalType::JSON();
  duckdb::Vector vec{json, documents.size()};
  auto* const texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  for (size_t i = 0; i != documents.size(); ++i) {
    texts[i] = duckdb::string_t{documents[i]};
  }
  sink.SwitchColumn(ColumnDescriptor{col_id, json}, vec, documents.size());
  sink.Finish();
  _dir.Commit(trx);

  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  auto& segment = reader[0];
  using Rows = std::vector<irs::doc_id_t>;
  const auto rows_of = [&](irs::field_id field, irs::DictMember member,
                           irs::bytes_view term = irs::kSlotTerm) {
    Rows rows;
    if (const auto* dict = segment.Field(field, irs::JsonLayout::Of(member))) {
      dict->ReadDocs(term, [&](irs::doc_id_t doc) {
        rows.push_back(doc);
        return true;
      });
    }
    return rows;
  };
  const auto field_of = [&](std::string_view key) {
    irs::bstring path;
    irs::AppendKeyStep(path, key);
    return segment.Base().PathField(col_id, path);
  };
  irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
  const auto fifteen = irs::numeric_utils::EncodeNumericTerm(buf, 15.);
  using enum irs::DictMember;
  const auto v = field_of("v");
  EXPECT_EQ((Rows{0, 6}), rows_of(v, TextNumbers, fifteen));
  EXPECT_EQ((Rows{1}), rows_of(v, Numbers, fifteen));
  irs::byte_type wide[irs::numeric_utils::kNumericTermMaxSize];
  EXPECT_EQ((Rows{9}), rows_of(v, TextNumbers,
                               irs::numeric_utils::EncodeNumericTerm(
                                 wide, 18446744073709551616.)));
  EXPECT_EQ((Rows{2}), rows_of(v, TextTrue));
  EXPECT_EQ((Rows{3}), rows_of(v, TextFalse));
  EXPECT_EQ((Rows{5}), rows_of(v, True));
  EXPECT_EQ((Rows{7}), rows_of(col_id, TextNumbers, fifteen));
  EXPECT_EQ((Rows{8}), rows_of(col_id, TextFalse));
  const auto w = field_of("w");
  for (const auto member : {TextNumbers, TextFalse, TextTrue}) {
    EXPECT_EQ(nullptr, segment.Field(w, irs::JsonLayout::Of(member)));
  }
}

// Corner case: string with leading null byte is preserved verbatim in the
// term dict (the old test used the legacy 2-slice prefix encoding to assert
// the same thing; under the Vector-native API the bytes just go through).
TEST_F(DuckDBSearchSinkWriterTest, InsertStringPrefix) {
  auto trx = _dir.Session();
  const connector::ColumnId col_id{1};
  DuckDBSearchSinkInsertWriter sink{trx, AnalyzerProvider, {col_id}};

  auto pk_vec = MakeNumericVector<int64_t>(duckdb::LogicalType::BIGINT, {1});
  sink.Init(1, &pk_vec);

  // Literal 4-byte term: \x0 'f' 'o' 'o'.
  auto vec = MakeVarcharVector({std::string_view{"\x0foo", 4}});
  sink.SwitchColumn(ColumnDescriptor{col_id, duckdb::LogicalType::VARCHAR}, vec,
                    1);
  sink.Finish();
  _dir.Commit(trx);
  auto reader = _dir.Read();
  ASSERT_EQ(1, reader.size());
  ASSERT_EQ(1, reader.Docs());
  ASSERT_EQ(1, reader.LiveDocs());
  auto& segment = reader[0];
  const auto* cs_reader = &segment.Base().Reader();
  ASSERT_NE(nullptr, cs_reader);
  const auto* pk_column = cs_reader->Column(kPKFieldId);
  ASSERT_NE(nullptr, pk_column);
  irs::ReadContext pk_ctx{*cs_reader};
  auto read_pk_at = [&](uint64_t row) -> int64_t {
    auto pk_state = pk_column->InitScan(pk_ctx);
    duckdb::Vector out(duckdb::LogicalType::BIGINT, 1);
    const std::array<uint64_t, 1> rows{row};
    irs::column_internal::GatherRows(*pk_column, pk_state, rows, out, 0);
    return duckdb::FlatVector::GetData<int64_t>(out)[0];
  };

  auto varchar_terms = segment.Field(connector::ColumnId{1});
  ASSERT_NE(nullptr, varchar_terms);
  auto varchar_terms_itr = varchar_terms->iterator();
  ASSERT_NE(nullptr, varchar_terms_itr);
  ASSERT_TRUE(varchar_terms_itr->seek(
    irs::ViewCast<irs::byte_type>(std::string_view{"\x0foo", 4})));

  auto varchar_postings = Docs(*varchar_terms, varchar_terms_itr->cookie());
  ASSERT_TRUE(!irs::doc_limits::eof(varchar_postings->Next()));
  ASSERT_EQ(1, read_pk_at(varchar_postings->Value()));
}

// JSON-path-on-column writer was removed when JSON paths were unified
// under indexed expressions; per-leaf-type field emission for JSON is now
// covered end-to-end by sqllogic `inverted_index_json.test`.

}  // namespace
