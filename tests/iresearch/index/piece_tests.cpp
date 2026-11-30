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

#include <algorithm>
#include <array>
#include <duckdb/common/vector/immutable_strings.hpp>
#include <duckdb/storage/storage_info.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/formats/column/col_reader.hpp>
#include <iresearch/formats/column/hot_column_reader.hpp>
#include <iresearch/formats/column/norm_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/index_writer.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_reader_impl.hpp>
#include <iresearch/utils/async.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/levenshtein_acceptor.hpp>
#include <iresearch/utils/levenshtein_utils.hpp>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "test_index_writer.hpp"
#include "tests_shared.hpp"
#include "token_sink_utils.hpp"

namespace {

using namespace irs;

struct ReplayToken {
  std::string term;
  uint32_t inc;
  uint32_t offs_start;
  uint32_t offs_end;
};

class ReplayStream final : public analysis::TypedTokenizer<ReplayStream> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "ReplayStream";
  }

  void Reset(const std::vector<ReplayToken>* tokens) noexcept {
    _tokens = tokens;
  }

  irs::TokenTraits Traits() const noexcept final {
    return {
      .explicit_pos = true,
      .offsets = true,
    };
  }

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t, TokenSink& sink) {
    uint32_t pos = 0;
    for (const auto& t : *_tokens) {
      pos += t.inc;
      ::tests::EmitCopy<Layout>(
        sink,
        bytes_view{reinterpret_cast<const byte_type*>(t.term.data()),
                   t.term.size()},
        pos, Offs{t.offs_start, t.offs_end});
    }
    return true;
  }

 private:
  const std::vector<ReplayToken>* _tokens = nullptr;
};

struct ReplayField {
  field_id Id() const noexcept { return id; }
  IndexFeatures GetIndexFeatures() const noexcept { return features; }
  analysis::Tokenizer& GetTokens() const noexcept { return *stream; }
  std::string_view Value() const noexcept { return {}; }

  field_id id;
  IndexFeatures features;
  ReplayStream* stream;
};

constexpr field_id kText = 1;
constexpr field_id kKeyword = 2;
constexpr field_id kFreqOnly = 3;
constexpr field_id kKey = 10;
constexpr auto kTextFeatures = IndexFeatures::Freq | IndexFeatures::Pos |
                               IndexFeatures::Offs | IndexFeatures::Norm;
constexpr auto kKeywordFeatures = IndexFeatures::Freq | IndexFeatures::Pos;
constexpr auto kFreqOnlyFeatures = IndexFeatures::Freq;

std::vector<ReplayToken> MakeDocTokens(uint32_t seed, size_t count) {
  std::vector<ReplayToken> tokens;
  tokens.reserve(count);
  uint32_t offs = 0;
  uint64_t state = seed * 2654435761u + 1;
  for (size_t i = 0; i < count; ++i) {
    state = state * 6364136223846793005ull + 1442695040888963407ull;
    const auto rank = static_cast<uint32_t>((state >> 33) % 300);
    std::string term = "t" + std::to_string(rank * rank % 997);
    const auto len = static_cast<uint32_t>(term.size());
    const uint32_t inc = (i != 0 && (state >> 21) % 16 == 0) ? 0 : 1;
    tokens.push_back({std::move(term), inc, offs, offs + len});
    offs += len + 1;
  }
  return tokens;
}

void InsertDocs(IndexWriter::Transaction& trx, uint32_t docs,
                uint32_t first = 0, std::span<const int64_t> keys = {}) {
  ReplayStream text;
  ReplayStream keyword;
  ReplayStream freq;
  for (uint32_t d = first; d < first + docs; ++d) {
    auto doc = trx.Insert();
    if (!keys.empty()) {
      ::tests::merge::WriteValue(doc, kKey, duckdb::LogicalType::BIGINT,
                                 duckdb::Value::BIGINT(keys[d]));
    }
    const auto text_tokens = MakeDocTokens(d, 3 + d % 40);
    text.Reset(&text_tokens);
    ASSERT_TRUE(
      ::tests::InsertField(doc, ReplayField{kText, kTextFeatures, &text}));
    const std::vector<ReplayToken> kw = {
      {"cat" + std::to_string(d % 17), 1, 0, 0}};
    keyword.Reset(&kw);
    ASSERT_TRUE(::tests::InsertField(
      doc, ReplayField{kKeyword, kKeywordFeatures, &keyword}));
    if (d % 4 != 0) {
      const std::vector<ReplayToken> fo = {
        {"bucket" + std::to_string(d % 5), 1, 0, 0},
        {"bucket" + std::to_string((d + 1) % 5), 1, 0, 0}};
      freq.Reset(&fo);
      ASSERT_TRUE(::tests::InsertField(
        doc, ReplayField{kFreqOnly, kFreqOnlyFeatures, &freq}));
    }
  }
}

struct Postings {
  std::vector<doc_id_t> docs;
  std::vector<uint32_t> freqs;
  std::vector<uint32_t> pos;
  std::vector<uint32_t> offs_start;
  std::vector<uint32_t> offs_len;

  bool operator==(const Postings&) const = default;
};

Postings ReadPostings(TermPostings& it, IndexFeatures features) {
  const bool has_freq = IndexFeatures::None != (features & IndexFeatures::Freq);
  const bool has_pos = IndexFeatures::None != (features & IndexFeatures::Pos);
  const bool has_offs = IndexFeatures::None != (features & IndexFeatures::Offs);
  Postings out;
  doc_id_t docs[doc_limits::kBlockSize];
  uint32_t freqs[doc_limits::kBlockSize];
  while (const auto n = it.NextDocs(docs, has_freq ? freqs : nullptr)) {
    out.docs.insert(out.docs.end(), docs, docs + n);
    if (!has_freq) {
      continue;
    }
    out.freqs.insert(out.freqs.end(), freqs, freqs + n);
    if (!has_pos) {
      continue;
    }
    uint64_t total = 0;
    for (uint32_t i = 0; i != n; ++i) {
      total += freqs[i];
    }
    const auto at = out.pos.size();
    out.pos.resize(at + total);
    if (has_offs) {
      out.offs_start.resize(at + total);
      out.offs_len.resize(at + total);
      it.NextPositions(out.pos.data() + at, out.offs_start.data() + at,
                       out.offs_len.data() + at, static_cast<uint32_t>(total));
    } else {
      it.NextPositions(out.pos.data() + at, nullptr, nullptr,
                       static_cast<uint32_t>(total));
    }
  }
  return out;
}

void ExpectSameField(const TermReader& expected, const TermReader& actual) {
  EXPECT_EQ(expected.size(), actual.size());
  EXPECT_EQ(expected.docs_count(), actual.docs_count());
  EXPECT_EQ(expected.min(), actual.min());
  EXPECT_EQ(expected.max(), actual.max());
  EXPECT_EQ(expected.meta().index_features, actual.meta().index_features);
  EXPECT_EQ(expected.meta().norm, actual.meta().norm);
  EXPECT_EQ(expected.meta().dict, actual.meta().dict);
  EXPECT_EQ(expected.key_width, actual.key_width);
  EXPECT_EQ(expected.total_term_freq(), actual.total_term_freq());
  const auto features = expected.meta().index_features;
  auto e = expected.iterator();
  auto a = actual.iterator();
  while (e->next()) {
    ASSERT_TRUE(a->next());
    ASSERT_EQ(e->value(), a->value());
    EXPECT_EQ(e->cookie().docs_count, a->cookie().docs_count);
    EXPECT_EQ(e->cookie().freq, a->cookie().freq);
    EXPECT_EQ(ReadPostings(*e->postings(features), features),
              ReadPostings(*a->postings(features), features));
    EXPECT_EQ(expected.Lookup(e->value()).docs_count,
              actual.Lookup(e->value()).docs_count);
    std::vector<doc_id_t> expected_docs;
    std::vector<doc_id_t> actual_docs;
    expected.ReadDocs(e->value(), [&](doc_id_t doc) {
      expected_docs.push_back(doc);
      return true;
    });
    actual.ReadDocs(e->value(), [&](doc_id_t doc) {
      actual_docs.push_back(doc);
      return true;
    });
    EXPECT_EQ(expected_docs, actual_docs);
  }
  EXPECT_FALSE(a->next());
  EXPECT_EQ(
    0,
    actual.Lookup(ViewCast<byte_type>(std::string_view{"absent"})).docs_count);
}

void ExpectSameSegment(const SubReader& expected, const SubReader& actual) {
  EXPECT_EQ(expected.docs_count(), actual.docs_count());
  EXPECT_EQ(expected.live_docs_count(), actual.live_docs_count());
  const auto expected_ids = expected.field_ids();
  const auto actual_ids = actual.field_ids();
  ASSERT_EQ(std::vector<field_id>(expected_ids.begin(), expected_ids.end()),
            std::vector<field_id>(actual_ids.begin(), actual_ids.end()));
  for (const auto id : expected_ids) {
    const auto expected_fields = expected.fields(id);
    const auto actual_fields = actual.fields(id);
    ASSERT_EQ(expected_fields.size(), actual_fields.size());
    for (size_t i = 0; i != expected_fields.size(); ++i) {
      ExpectSameField(*expected_fields[i], *actual_fields[i]);
    }
  }
  const auto norm = expected.fields(kText).front()->meta().norm;
  ASSERT_TRUE(field_limits::valid(norm));
  auto expected_norms = expected.norms(norm);
  auto actual_norms = actual.norms(norm);
  ASSERT_NE(nullptr, expected_norms);
  ASSERT_NE(nullptr, actual_norms);
  for (doc_id_t doc = doc_limits::min();
       doc != doc_limits::min() + expected.docs_count(); ++doc) {
    EXPECT_EQ(expected_norms->Get(doc), actual_norms->Get(doc));
  }
}

TEST(PieceTest, WrittenPiecesReadLikeFlushedSegment) {
  constexpr uint32_t kDocs = 300;
  constexpr uint32_t kPieceDocs = 100;

  ::tests::IndexDir flushed_dir{DuckDBEngine::Instance().instance(),

                                TestEnv::MemoryRoot()};
  auto flushed_writer = ::tests::IndexWriter::Make(
    flushed_dir, ::tests::kOmCreate, irs::tests::DefaultWriterOptions());
  {
    auto trx = flushed_writer->GetBatch();
    InsertDocs(trx.Native(), kDocs);
    ASSERT_TRUE(trx.Commit());
  }
  ASSERT_TRUE(flushed_writer->RefreshCommit());
  const auto flushed = flushed_writer->GetSnapshot();
  ASSERT_EQ(1, flushed.size());

  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),

                              TestEnv::MemoryRoot()};
  auto piece_writer =
    IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(), piece_dir.Root(),
                      irs::tests::DefaultWriterOptions());
  std::vector<SegmentReader> pieces;
  for (uint32_t first = 0; first != kDocs; first += kPieceDocs) {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    InsertDocs(trx, kPieceDocs, first);
    auto piece = trx.SealPiece(first + 1);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    pieces.emplace_back(std::move(piece));
  }
  const auto files = piece_dir.Files().size();
  EXPECT_EQ(0, files);

  CompositeReader source{std::move(pieces), /*stats=*/false};
  ::tests::IndexDir written_dir{DuckDBEngine::Instance().instance(),
                                TestEnv::MemoryRoot()};
  auto writer =
    IndexWriter::Make(written_dir.Db(), written_dir.Fs(), written_dir.Root(),
                      irs::tests::DefaultWriterOptions());
  auto written = GetBlocking(writer->WriteAsync(
    std::move(source), writer->NextSegmentId(), nullptr, [] { return true; },
    nullptr));
  ASSERT_NE(nullptr, written.reader);
  EXPECT_EQ(kDocs / kPieceDocs, written.maps.size());
  ExpectSameSegment(flushed[0], *written.reader);
}

TEST(PieceTest, SortedWriteOutPutsPiecesInKeyOrder) {
  constexpr std::array<uint32_t, 4> kPieceDocs{1, 37, 100, 162};
  constexpr uint32_t kDocs = 300;
  std::vector<int64_t> keys(kDocs);
  std::iota(keys.begin(), keys.end(), int64_t{0});
  std::shuffle(keys.begin(), keys.end(), std::mt19937_64{3});
  const auto make_options = [](bool sorted) {
    auto options = irs::tests::DefaultWriterOptions();
    options.column_options = [](field_id) { return ColumnOptions{}; };
    if (sorted) {
      options.sort = {{.column = kKey, .order = duckdb::OrderType::DESCENDING}};
    }
    return options;
  };

  ::tests::IndexDir flushed_dir{DuckDBEngine::Instance().instance(),
                                TestEnv::MemoryRoot()};
  auto flushed_writer = ::tests::IndexWriter::Make(
    flushed_dir, ::tests::kOmCreate, make_options(true));
  {
    auto trx = flushed_writer->GetBatch();
    InsertDocs(trx.Native(), kDocs, 0, keys);
    ASSERT_TRUE(trx.Commit());
  }
  ASSERT_TRUE(flushed_writer->RefreshCommit());
  const auto flushed = flushed_writer->GetSnapshot();
  ASSERT_EQ(1, flushed.size());

  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),
                              TestEnv::MemoryRoot()};
  auto piece_writer = IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(),
                                        piece_dir.Root(), make_options(false));
  std::vector<SegmentReader> pieces;
  uint32_t first = 0;
  for (const auto docs : kPieceDocs) {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    InsertDocs(trx, docs, first, keys);
    auto piece = trx.SealPiece(first + 1);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    pieces.emplace_back(std::move(piece));
    first += docs;
  }
  ASSERT_EQ(kDocs, first);

  CompositeReader source{std::move(pieces), /*stats=*/false};
  ::tests::IndexDir written_dir{DuckDBEngine::Instance().instance(),
                                TestEnv::MemoryRoot()};
  auto writer = IndexWriter::Make(written_dir.Db(), written_dir.Fs(),
                                  written_dir.Root(), make_options(true));
  auto written = GetBlocking(writer->WriteAsync(
    std::move(source), writer->NextSegmentId(), nullptr, [] { return true; },
    nullptr));
  ASSERT_NE(nullptr, written.reader);
  ExpectSameSegment(flushed[0], *written.reader);
  const auto values = ::tests::merge::LiveValues(*written.reader, kKey);
  ASSERT_EQ(kDocs, values.size());
  for (uint32_t row = 0; row != kDocs; ++row) {
    ASSERT_EQ(int64_t{kDocs - 1 - row}, values[row].GetValue<int64_t>())
      << row;
  }
  uint64_t ranks = 0;
  for (const auto& map : written.maps) {
    for (auto rank = map.rank_begin; rank != map.rank_end; ++rank) {
      const auto key = keys[map.source - 1 + rank];
      ASSERT_EQ(kDocs - 1 - key,
                int64_t{TargetOf(map, rank) - doc_limits::min()})
        << map.source << " " << rank;
      ++ranks;
    }
  }
  EXPECT_EQ(kDocs, ranks);
}

TEST(PieceTest, MergedPiecesReadLikeFlushedSegment) {
  constexpr std::array<uint32_t, 5> kPieceDocs{1, 1, 37, 100, 161};
  constexpr uint32_t kDocs = 300;

  ::tests::IndexDir flushed_dir{DuckDBEngine::Instance().instance(),

                                TestEnv::MemoryRoot()};
  auto flushed_writer = ::tests::IndexWriter::Make(
    flushed_dir, ::tests::kOmCreate, irs::tests::DefaultWriterOptions());
  {
    auto trx = flushed_writer->GetBatch();
    InsertDocs(trx.Native(), kDocs);
    ASSERT_TRUE(trx.Commit());
  }
  ASSERT_TRUE(flushed_writer->RefreshCommit());
  const auto flushed = flushed_writer->GetSnapshot();
  ASSERT_EQ(1, flushed.size());

  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),

                              TestEnv::MemoryRoot()};
  auto piece_writer =
    IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(), piece_dir.Root(),
                      irs::tests::DefaultWriterOptions());
  std::vector<SegmentReader> pieces;
  uint32_t first = 0;
  for (const auto docs : kPieceDocs) {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    InsertDocs(trx, docs, first);
    auto piece = trx.SealPiece(first + 1);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    pieces.emplace_back(std::move(piece));
    first += docs;
  }
  ASSERT_EQ(kDocs, first);

  CompositeReader source{std::move(pieces), /*stats=*/false};
  ::tests::IndexDir merged_dir{DuckDBEngine::Instance().instance(),
                               TestEnv::MemoryRoot()};
  auto writer =
    IndexWriter::Make(merged_dir.Db(), merged_dir.Fs(), merged_dir.Root(),
                      irs::tests::DefaultWriterOptions());
  const auto merged =
    writer->MergePieces(std::move(source), writer->NextSegmentId(), nullptr);
  ASSERT_NE(nullptr, merged.reader);
  EXPECT_EQ(kPieceDocs.size(), merged.maps.size());
  ExpectSameSegment(flushed[0], *merged.reader);
  const auto files = merged_dir.Files().size();
  EXPECT_EQ(0, files);
}

TEST(PieceTest, PieceStringsAreSharedWhenScannedAndOwnedWhenMerged) {
  constexpr field_id kLabel = 11;
  constexpr std::array<uint32_t, 2> kPieceDocs{37, 100};
  const auto label = [](uint32_t d) {
    return absl::StrCat(std::string(40, 'x'), d);
  };
  const auto make_options = [] {
    auto options = irs::tests::DefaultWriterOptions();
    options.column_options = [](field_id) { return ColumnOptions{}; };
    return options;
  };
  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),
                              TestEnv::MemoryRoot()};
  auto piece_writer = IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(),
                                        piece_dir.Root(), make_options());
  std::vector<SegmentReader> pieces;
  uint64_t bytes = 0;
  uint32_t first = 0;
  for (const auto docs : kPieceDocs) {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    for (uint32_t d = first; d != first + docs; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(doc, kLabel, duckdb::LogicalType::VARCHAR,
                                 duckdb::Value{label(d)});
      bytes += label(d).size();
    }
    auto piece = trx.SealPiece(first + 1);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    const auto& columns = *piece->GetColReader();
    const auto* column = columns.Column(kLabel);
    ASSERT_NE(nullptr, column);
    ReadContext ctx{columns};
    auto state = column->InitScan(ctx);
    duckdb::Vector values{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    column->Scan(state, values, docs);
    const auto& heap = values.GetBufferRef()->GetAuxiliaryData();
    ASSERT_TRUE(heap);
    EXPECT_TRUE(duckdb::ImmutableStrings::Certified(*heap));
    pieces.emplace_back(std::move(piece));
    first += docs;
  }

  CompositeReader source{std::move(pieces), /*stats=*/false};
  ::tests::IndexDir merged_dir{DuckDBEngine::Instance().instance(),
                               TestEnv::MemoryRoot()};
  auto writer = IndexWriter::Make(merged_dir.Db(), merged_dir.Fs(),
                                  merged_dir.Root(), make_options());
  const auto merged =
    writer->MergePieces(std::move(source), writer->NextSegmentId(), nullptr);
  ASSERT_NE(nullptr, merged.reader);
  const auto* column = merged.reader->GetColReader()->Column(kLabel);
  ASSERT_NE(nullptr, column);
  EXPECT_LE(bytes, utils::downCast<HotColumnReader>(*column).Bytes());
}

TEST(PieceTest, MergedChunksWithoutStringsAddNoHeapToScans) {
  constexpr field_id kLabel = 11;
  constexpr field_id kOther = 12;
  constexpr uint32_t kLabeled = 10;
  constexpr uint32_t kUnlabeled = 3 * STANDARD_VECTOR_SIZE;
  const auto make_options = [] {
    auto options = irs::tests::DefaultWriterOptions();
    options.column_options = [](field_id) { return ColumnOptions{}; };
    return options;
  };
  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),
                              TestEnv::MemoryRoot()};
  auto piece_writer = IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(),
                                        piece_dir.Root(), make_options());
  std::vector<SegmentReader> pieces;
  {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    for (uint32_t d = 0; d != kLabeled; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(doc, kLabel, duckdb::LogicalType::VARCHAR,
                                 duckdb::Value{absl::StrCat("x", d)});
    }
    auto piece = trx.SealPiece(1);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    pieces.emplace_back(std::move(piece));
  }
  {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    for (uint32_t d = 0; d != kUnlabeled; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(doc, kOther, duckdb::LogicalType::BIGINT,
                                 duckdb::Value::BIGINT(d));
    }
    auto piece = trx.SealPiece(kLabeled + 1);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    ASSERT_EQ(nullptr, piece->GetColReader()->Column(kLabel));
    pieces.emplace_back(std::move(piece));
  }

  CompositeReader source{std::move(pieces), /*stats=*/false};
  ::tests::IndexDir merged_dir{DuckDBEngine::Instance().instance(),
                               TestEnv::MemoryRoot()};
  auto writer = IndexWriter::Make(merged_dir.Db(), merged_dir.Fs(),
                                  merged_dir.Root(), make_options());
  const auto merged =
    writer->MergePieces(std::move(source), writer->NextSegmentId(), nullptr);
  ASSERT_NE(nullptr, merged.reader);
  const auto& columns = *merged.reader->GetColReader();
  const auto* column = columns.Column(kLabel);
  ASSERT_NE(nullptr, column);
  ReadContext ctx{columns};
  auto state = column->InitScan(ctx);
  duckdb::Vector labeled{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  column->Scan(state, labeled, STANDARD_VECTOR_SIZE);
  EXPECT_TRUE(labeled.GetBufferRef()->GetAuxiliaryData());
  duckdb::Vector nulls{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  column->Scan(state, nulls, STANDARD_VECTOR_SIZE);
  EXPECT_FALSE(nulls.GetBufferRef()->GetAuxiliaryData());
  EXPECT_FALSE(duckdb::FlatVector::Validity(nulls).RowIsValid(0));
}

TEST(PieceTest, MergedPiecesKnowTheirDecodedColumnSizes) {
  constexpr field_id kLabel = 11;
  constexpr field_id kNumber = 12;
  auto options = irs::tests::DefaultWriterOptions();
  options.column_options = [](field_id) { return ColumnOptions{}; };
  options.pack = true;
  options.record_decoded_sizes = true;
  ::tests::IndexDir dir{DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
  auto writer =
    IndexWriter::Make(dir.Db(), dir.Fs(), dir.Root(), std::move(options));
  const auto seal = [&](uint32_t first, uint32_t docs, bool numbers) {
    auto trx = writer->GetBatch();
    trx.SetHot(0);
    for (uint32_t d = first; d != first + docs; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(
        doc, kLabel, duckdb::LogicalType::VARCHAR,
        duckdb::Value{absl::StrCat(std::string(40, 'x'), d)});
      if (numbers) {
        ::tests::merge::WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
                                   duckdb::Value::BIGINT(d));
      }
    }
    auto piece = trx.SealPiece(first + 1);
    trx.Abort();
    return piece;
  };
  const auto decoded = [](const SubReader& reader, field_id id) {
    return reader.GetColReader()->DecodedBytes(id);
  };
  const auto merge = [&](std::shared_ptr<const SegmentReaderImpl> first,
                         std::shared_ptr<const SegmentReaderImpl> second) {
    std::vector<SegmentReader> pieces;
    pieces.emplace_back(std::move(first));
    pieces.emplace_back(std::move(second));
    return GetBlocking(writer->WriteAsync(
      CompositeReader{std::move(pieces), /*stats=*/false},
      writer->NextSegmentId(), nullptr, [] { return true; }, nullptr));
  };

  const auto a = seal(0, 300, true);
  const auto b = seal(300, 200, false);
  ASSERT_NE(nullptr, a);
  ASSERT_NE(nullptr, b);
  const auto labels = decoded(*a, kLabel) + decoded(*b, kLabel);
  const auto numbers = decoded(*a, kNumber) +
                       200 * NullRowBytes(duckdb::LogicalType::BIGINT);
  EXPECT_LT(300 * 40, decoded(*a, kLabel));
  const auto merged = merge(a, b);
  ASSERT_NE(nullptr, merged.reader);
  EXPECT_EQ(labels, decoded(*merged.reader, kLabel));
  EXPECT_EQ(numbers, decoded(*merged.reader, kNumber));

  const auto c = seal(500, 100, true);
  ASSERT_NE(nullptr, c);
  const auto again = merge(merged.reader, c);
  ASSERT_NE(nullptr, again.reader);
  EXPECT_EQ(labels + decoded(*c, kLabel), decoded(*again.reader, kLabel));
  EXPECT_EQ(numbers + decoded(*c, kNumber), decoded(*again.reader, kNumber));
}

TEST(PieceTest, SealedPieceReadsLikeFlushedSegment) {
  constexpr uint32_t kDocs = 300;

  ::tests::IndexDir flushed_dir{DuckDBEngine::Instance().instance(),

                                TestEnv::MemoryRoot()};
  auto flushed_writer = ::tests::IndexWriter::Make(
    flushed_dir, ::tests::kOmCreate, irs::tests::DefaultWriterOptions());
  {
    auto trx = flushed_writer->GetBatch();
    InsertDocs(trx.Native(), kDocs);
    ASSERT_TRUE(trx.Commit());
  }
  ASSERT_TRUE(flushed_writer->RefreshCommit());
  const auto flushed = flushed_writer->GetSnapshot();
  ASSERT_EQ(1, flushed.size());
  const auto& expected = flushed[0];

  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),

                              TestEnv::MemoryRoot()};
  auto piece_writer =
    IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(), piece_dir.Root(),
                      irs::tests::DefaultWriterOptions());
  std::shared_ptr<const SegmentReaderImpl> piece;
  {
    auto trx = piece_writer->GetBatch();
    trx.SetHot(0);
    InsertDocs(trx, kDocs);
    piece = trx.SealPiece(42);
    trx.Abort();
  }
  ASSERT_NE(nullptr, piece);
  EXPECT_EQ(42, piece->Id());
  EXPECT_EQ(expected.docs_count(), piece->docs_count());
  EXPECT_EQ(expected.live_docs_count(), piece->live_docs_count());

  const auto expected_ids = expected.field_ids();
  const auto actual_ids = piece->field_ids();
  ASSERT_EQ(std::vector<field_id>(expected_ids.begin(), expected_ids.end()),
            std::vector<field_id>(actual_ids.begin(), actual_ids.end()));
  for (const auto id : expected_ids) {
    const auto expected_fields = expected.fields(id);
    const auto actual_fields = piece->fields(id);
    ASSERT_EQ(expected_fields.size(), actual_fields.size());
    for (size_t i = 0; i != expected_fields.size(); ++i) {
      ExpectSameField(*expected_fields[i], *actual_fields[i]);
    }
  }

  const auto norm = expected.fields(kText).front()->meta().norm;
  ASSERT_TRUE(field_limits::valid(norm));
  auto expected_norms = expected.norms(norm);
  auto actual_norms = piece->norms(norm);
  ASSERT_NE(nullptr, expected_norms);
  ASSERT_NE(nullptr, actual_norms);
  for (doc_id_t doc = doc_limits::min(); doc != doc_limits::min() + kDocs;
       ++doc) {
    EXPECT_EQ(expected_norms->Get(doc), actual_norms->Get(doc));
  }
}

TEST(PieceTest, AbortedPieceRemovesItsFiles) {
  ::tests::IndexDir dir{DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
  auto writer = IndexWriter::Make(dir.Db(), dir.Fs(), dir.Root(),
                                  irs::tests::DefaultWriterOptions());
  {
    auto trx = writer->GetBatch();
    trx.SetHot(0);
    const std::vector<ReplayToken> short_doc = {{"word", 1, 0, 4}};
    const std::vector<ReplayToken> long_doc = {{"word", 1, 0, 4},
                                               {"more", 1, 5, 9}};
    ReplayStream text;
    for (uint64_t d = 0; d <= DEFAULT_ROW_GROUP_SIZE; ++d) {
      text.Reset(d % 2 == 0 ? &short_doc : &long_doc);
      auto doc = trx.Insert();
      ASSERT_TRUE(
        ::tests::InsertField(doc, ReplayField{kText, kTextFeatures, &text}));
    }
    trx.Abort();
  }
  const auto files = dir.Files().size();
  EXPECT_EQ(0, files);
}

TEST(PieceTest, SealsSingleDocumentPieces) {
  ::tests::IndexDir dir{DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
  auto writer = IndexWriter::Make(dir.Db(), dir.Fs(), dir.Root(),
                                  irs::tests::DefaultWriterOptions());
  for (uint64_t id = 1; id != 4; ++id) {
    auto trx = writer->GetBatch();
    trx.SetHot(0);
    InsertDocs(trx, 1);
    const auto piece = trx.SealPiece(id);
    trx.Abort();
    ASSERT_NE(nullptr, piece);
    EXPECT_EQ(id, piece->Id());
    EXPECT_EQ(1, piece->docs_count());
    const auto fields = piece->fields(kText);
    ASSERT_EQ(1, fields.size());
    const auto norm = fields.front()->meta().norm;
    auto norms = piece->norms(norm);
    ASSERT_NE(nullptr, norms);
    EXPECT_EQ(3, norms->Get(doc_limits::min()));
    const ReadContext context{*piece->GetColReader(), /*random_access=*/false};
    EXPECT_EQ(DEFAULT_BLOCK_ALLOC_SIZE, context.GetBlockAllocSize());
  }
}

TEST(PieceTest, FuzzyWalksPublishTheirDistanceFromTheStart) {
  constexpr uint32_t kDocs = 50;
  ::tests::IndexDir flushed_dir{DuckDBEngine::Instance().instance(),
                                TestEnv::MemoryRoot()};
  auto flushed_writer = ::tests::IndexWriter::Make(
    flushed_dir, ::tests::kOmCreate, irs::tests::DefaultWriterOptions());
  {
    auto trx = flushed_writer->GetBatch();
    InsertDocs(trx.Native(), kDocs);
    ASSERT_TRUE(trx.Commit());
  }
  ASSERT_TRUE(flushed_writer->RefreshCommit());
  const auto flushed = flushed_writer->GetSnapshot();
  ASSERT_EQ(1, flushed.size());

  ::tests::IndexDir piece_dir{DuckDBEngine::Instance().instance(),

                              TestEnv::MemoryRoot()};
  auto piece_writer =
    IndexWriter::Make(piece_dir.Db(), piece_dir.Fs(), piece_dir.Root(),
                      irs::tests::DefaultWriterOptions());
  auto trx = piece_writer->GetBatch();
  trx.SetHot(0);
  InsertDocs(trx, kDocs);
  const auto piece = trx.SealPiece(9);
  trx.Abort();
  ASSERT_NE(nullptr, piece);

  const auto description = MakeParametricDescription(1, false);
  const auto walk = [&](const TermReader& field, const auto& acceptor) {
    std::vector<std::pair<std::string, byte_type>> terms;
    auto it = field.iterator(acceptor);
    const auto* payload = irs::get<PayAttr>(*it);
    EXPECT_NE(nullptr, payload);
    if (!payload) {
      return terms;
    }
    EXPECT_EQ(1, payload->value.size());
    while (it->next()) {
      terms.emplace_back(ViewCast<char>(it->value()), payload->value[0]);
    }
    return terms;
  };
  for (const bool bytes : {false, true}) {
    SCOPED_TRACE(testing::Message("bytes ") << bytes);
    const auto fuzzy = MakeLevenshteinAcceptor(
      description, kEmptyStringView<byte_type>,
      ViewCast<byte_type>(std::string_view{"cat1"}), bytes);
    const auto prefix = MakeLevenshteinPrefixAcceptor(fuzzy);
    const auto expected = walk(*flushed[0].fields(kKeyword).front(), *fuzzy);
    EXPECT_FALSE(expected.empty());
    EXPECT_EQ(expected, walk(*piece->fields(kKeyword).front(), *fuzzy));
    const auto starting = walk(*flushed[0].fields(kKeyword).front(), *prefix);
    EXPECT_FALSE(starting.empty());
    EXPECT_EQ(starting, walk(*piece->fields(kKeyword).front(), *prefix));
  }
}

TEST(PieceTest, SeeksAndRangesFollowTheSortedTerms) {
  ::tests::IndexDir dir{DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
  auto writer = IndexWriter::Make(dir.Db(), dir.Fs(), dir.Root(),
                                  irs::tests::DefaultWriterOptions());
  auto trx = writer->GetBatch();
  trx.SetHot(0);
  InsertDocs(trx, 50);
  const auto piece = trx.SealPiece(7);
  trx.Abort();
  ASSERT_NE(nullptr, piece);
  const auto fields = piece->fields(kKeyword);
  ASSERT_EQ(1, fields.size());
  const auto& field = *fields.front();
  std::vector<std::string> terms;
  for (auto it = field.iterator(); it->next();) {
    terms.emplace_back(ViewCast<char>(it->value()));
  }
  ASSERT_EQ(17, terms.size());
  ASSERT_TRUE(absl::c_is_sorted(terms));

  auto it = field.iterator();
  EXPECT_EQ(SeekResult::Found,
            it->seek_ge(ViewCast<byte_type>(std::string_view{terms[5]})));
  EXPECT_EQ(terms[5], ViewCast<char>(it->value()));
  EXPECT_TRUE(it->next());
  EXPECT_EQ(terms[6], ViewCast<char>(it->value()));
  const auto between = terms[8] + "0";
  EXPECT_EQ(SeekResult::NotFound,
            it->seek_ge(ViewCast<byte_type>(std::string_view{between})));
  EXPECT_EQ(terms[9], ViewCast<char>(it->value()));
  EXPECT_EQ(SeekResult::End,
            it->seek_ge(ViewCast<byte_type>(std::string_view{"zzz"})));
  EXPECT_FALSE(it->seek(ViewCast<byte_type>(std::string_view{between})));

  const auto from = ViewCast<byte_type>(std::string_view{terms[2]});
  const auto to = ViewCast<byte_type>(std::string_view{terms[6]});
  std::vector<std::string> visited;
  EXPECT_FALSE(
    field.CoverRange(from, to, [&](bytes_view term, const PostingMeta& meta) {
      EXPECT_NE(0, meta.docs_count);
      visited.emplace_back(ViewCast<char>(term));
      return true;
    }));
  EXPECT_EQ(std::vector<std::string>(terms.begin() + 2, terms.begin() + 6),
            visited);

  std::vector<std::string> stopped;
  EXPECT_FALSE(
    field.CoverRange(from, to, [&](bytes_view term, const PostingMeta&) {
      stopped.emplace_back(ViewCast<char>(term));
      return stopped.size() < 2;
    }));
  EXPECT_EQ(std::vector<std::string>(terms.begin() + 2, terms.begin() + 4),
            stopped);

  std::vector<size_t> found;
  const std::vector<std::string> probes{terms[1], "cat-none", terms[3]};
  field.LookupBatch(
    probes.size(),
    [&](size_t i) { return ViewCast<byte_type>(std::string_view{probes[i]}); },
    [&](size_t i, const PostingMeta& meta) {
      EXPECT_NE(0, meta.docs_count);
      found.push_back(i);
    });
  EXPECT_EQ((std::vector<size_t>{0, 2}), found);
}

}  // namespace
