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
#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/analysis/typed_tokenizer_impl.hpp>
#include <iresearch/common/vector/immutable_strings.hpp>
#include <iresearch/formats/column/hot_column_reader.hpp>
#include <iresearch/formats/column/norm_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/posting/reader.hpp>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/merge_writer.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/filters/field_ref.hpp>
#include <iresearch/storage/storage_info.hpp>
#include <iresearch/utils/conjunction_acceptor.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/levenshtein_acceptor.hpp>
#include <iresearch/utils/levenshtein_default_pdp.hpp>
#include <iresearch/utils/levenshtein_utils.hpp>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/doc_generator.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "mock_tokenizer.hpp"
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

class ReplayStream final
  : public ::tests::MockTokenizer<
      ReplayStream, irs::TokenTraits{.explicit_pos = true, .offsets = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "ReplayStream";
  }

  void Reset(const std::vector<ReplayToken>* tokens) noexcept {
    _tokens = tokens;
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
constexpr std::string_view kTextPath = "body";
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

void InsertDocs(SegmentSession& trx, uint32_t docs, uint32_t first = 0,
                std::span<const int64_t> keys = {}, bool paths = false) {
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
    ASSERT_TRUE(::tests::InsertField(
      doc, ReplayField{::tests::FieldOrPath(doc, paths, kText, kTextPath),
                       kTextFeatures, &text}));
    const std::vector<ReplayToken> kw = {
      {"cat" + std::to_string(d % 17), 1, 0, 0}};
    keyword.Reset(&kw);
    ASSERT_TRUE(::tests::InsertField(
      doc, ReplayField{::tests::FieldOrPath(doc, paths, kKeyword, "kind"),
                       kKeywordFeatures, &keyword}));
    if (d % 4 != 0) {
      const std::vector<ReplayToken> fo = {
        {"bucket" + std::to_string(d % 5), 1, 0, 0},
        {"bucket" + std::to_string((d + 1) % 5), 1, 0, 0}};
      freq.Reset(&fo);
      ASSERT_TRUE(::tests::InsertField(
        doc, ReplayField{::tests::FieldOrPath(doc, paths, kFreqOnly, "tags"),
                         kFreqOnlyFeatures, &freq}));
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
  EXPECT_EQ(field_limits::valid(expected.meta().norm),
            field_limits::valid(actual.meta().norm));
  EXPECT_EQ(expected.meta().norm == expected.meta().id,
            actual.meta().norm == actual.meta().id);
  EXPECT_EQ(expected.meta().dict, actual.meta().dict);
  EXPECT_EQ(expected.key_width, actual.key_width);
  EXPECT_EQ(expected.total_term_freq(), actual.total_term_freq());
  const auto features = expected.meta().index_features;
  auto e = expected.iterator();
  auto a = actual.iterator();
  auto ep = OpenPostings(expected, features);
  auto ap = OpenPostings(actual, features);
  while (e->next()) {
    ASSERT_TRUE(a->next());
    ASSERT_EQ(e->value(), a->value());
    EXPECT_EQ(e->cookie().docs_count, a->cookie().docs_count);
    EXPECT_EQ(e->cookie().freq, a->cookie().freq);
    ep->Reset(e->cookie(), e->positions());
    ap->Reset(a->cookie(), a->positions());
    EXPECT_EQ(ReadPostings(*ep, features), ReadPostings(*ap, features));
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

absl::btree_map<FieldRef, field_id> IdsOfFields(const SegmentView& segment) {
  absl::btree_map<field_id, FieldRef> paths;
  segment.Base().VisitPaths({}, [&](field_id id, bytes_view key) {
    paths.emplace(
      id, FieldRef{.id = PathKeyRoot(key), .path = bstring{PathKeyPath(key)}});
  });
  absl::btree_map<FieldRef, field_id> ids;
  for (const auto id : segment.FieldIds()) {
    const auto field =
      field_limits::IsPath(id) ? paths.at(id) : FieldRef{.id = id};
    EXPECT_TRUE(ids.emplace(field, id).second);
  }
  return ids;
}

void ExpectSameSegment(const SegmentView& expected, const SegmentView& actual,
                       bool paths) {
  EXPECT_EQ(expected.Docs(), actual.Docs());
  EXPECT_EQ(expected.LiveDocs(), actual.LiveDocs());
  const auto expected_ids = IdsOfFields(expected);
  const auto actual_ids = IdsOfFields(actual);
  ASSERT_EQ(expected_ids.size(), actual_ids.size());
  for (auto e = expected_ids.begin(), a = actual_ids.begin();
       e != expected_ids.end(); ++e, ++a) {
    ASSERT_EQ(e->first, a->first);
    const auto expected_fields = expected.Fields(e->second);
    const auto actual_fields = actual.Fields(a->second);
    ASSERT_EQ(expected_fields.size(), actual_fields.size());
    for (size_t i = 0; i != expected_fields.size(); ++i) {
      if (e->second == field_limits::kPaths) {
        EXPECT_EQ(expected_fields[i]->size(), actual_fields[i]->size());
      } else {
        ExpectSameField(*expected_fields[i], *actual_fields[i]);
      }
    }
  }
  const auto norms_of = [&](const SegmentView& segment) {
    const auto text =
      ::tests::FieldOrPath(segment.Base(), paths, kText, kTextPath);
    EXPECT_EQ(paths, field_limits::IsPath(text));
    return segment.Norms(segment.Fields(text).front()->meta().norm);
  };
  auto expected_norms = norms_of(expected);
  auto actual_norms = norms_of(actual);
  ASSERT_NE(nullptr, expected_norms);
  ASSERT_NE(nullptr, actual_norms);
  for (doc_id_t doc = doc_limits::kMin, end = expected.Docs(); doc != end;
       ++doc) {
    EXPECT_EQ(expected_norms->Get(doc), actual_norms->Get(doc));
  }
}

TEST(PieceTest, WrittenPiecesReadLikeFlushedSegment) {
  constexpr uint32_t kDocs = 300;
  constexpr uint32_t kPieceDocs = 100;

  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    ::tests::IndexDir flushed_dir{TestEnv::MemoryRoot()};
    {
      auto flushed_writer = flushed_dir.Session();
      InsertDocs(flushed_writer, kDocs, 0, {}, paths);
      flushed_dir.Commit(flushed_writer);
    }
    const auto flushed = flushed_dir.Read();
    ASSERT_EQ(1, flushed.size());

    ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
    std::vector<WrittenSegment> pieces;
    for (uint32_t first = 0; first != kDocs; first += kPieceDocs) {
      auto trx = piece_dir.Session();
      trx.SetHot(first + 1);
      InsertDocs(trx, kPieceDocs, first, {}, paths);
      auto piece = trx.Seal();
      trx.Abort();
      ASSERT_NE(nullptr, piece.segment);
      pieces.push_back(std::move(piece));
    }
    const auto files = piece_dir.Files().size();
    EXPECT_EQ(0, files);

    ::tests::Reader source;
    source.Add(pieces);
    ::tests::IndexDir written_dir{TestEnv::MemoryRoot()};
    const ::tests::IndexOptions options;
    MergeWriter writer{written_dir.Directory(), options.Writer()};
    writer.Reset(source);
    const ::tests::merge::MergeSession session{1};
    const auto written =
      writer.Flush(session.Context(), NextSegmentId(written_dir.SegmentIds()),
                   [] { return true; });
    ASSERT_TRUE(written);
    ASSERT_NE(nullptr, written->segment);
    ExpectSameSegment(flushed[0], written->View(), paths);
  }
}

TEST(PieceTest, SortedWriteOutPutsPiecesInKeyOrder) {
  constexpr std::array<uint32_t, 4> kPieceDocs{1, 37, 100, 162};
  constexpr uint32_t kDocs = 300;
  std::vector<int64_t> keys(kDocs);
  std::iota(keys.begin(), keys.end(), int64_t{0});
  std::shuffle(keys.begin(), keys.end(), std::mt19937_64{3});
  const auto make_options = [](bool sorted) {
    ::tests::IndexOptions options;
    if (sorted) {
      options.sort =
        std::make_shared<const std::vector<SortKey>>(std::vector<SortKey>{
          {.column = kKey, .order = duckdb::OrderType::DESCENDING}});
    }
    return options;
  };

  const auto sorted_options = make_options(true);
  const auto plain_options = make_options(false);
  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    ::tests::IndexDir flushed_dir{TestEnv::MemoryRoot()};
    {
      auto trx = flushed_dir.Session(sorted_options);
      InsertDocs(trx, kDocs, 0, keys, paths);
      flushed_dir.Commit(trx);
    }
    const auto flushed = flushed_dir.Read();
    ASSERT_EQ(1, flushed.size());

    ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
    std::vector<WrittenSegment> pieces;
    uint32_t first = 0;
    for (const auto docs : kPieceDocs) {
      auto trx = piece_dir.Session(plain_options);
      trx.SetHot(first + 1);
      InsertDocs(trx, docs, first, keys, paths);
      auto piece = trx.Seal();
      trx.Abort();
      ASSERT_NE(nullptr, piece.segment);
      pieces.push_back(std::move(piece));
      first += docs;
    }
    ASSERT_EQ(kDocs, first);

    ::tests::Reader source;
    source.Add(pieces);
    ::tests::IndexDir written_dir{TestEnv::MemoryRoot()};
    const auto merge_options = make_options(true);
    MergeWriter writer{written_dir.Directory(), merge_options.Writer()};
    writer.Reset(source);
    const ::tests::merge::MergeSession session{1};
    const auto written = writer.Flush(
      session.Context(), NextSegmentId(written_dir.SegmentIds()),
      [] { return true; }, nullptr, /*presorted=*/false);
    ASSERT_TRUE(written);
    ASSERT_NE(nullptr, written->segment);
    ExpectSameSegment(flushed[0], written->View(), paths);
    const auto values = ::tests::merge::LiveValues(written->View(), kKey);
    ASSERT_EQ(kDocs, values.size());
    for (uint32_t row = 0; row != kDocs; ++row) {
      ASSERT_EQ(int64_t{kDocs - 1 - row}, values[row].GetValue<int64_t>())
        << row;
    }
    uint64_t mapped = 0;
    first = 0;
    for (size_t i = 0; i != kPieceDocs.size(); ++i) {
      for (uint32_t row = 0; row != kPieceDocs[i]; ++row) {
        ASSERT_EQ(kDocs - 1 - keys[first + row],
                  int64_t{writer[i].remap.Remap(row)})
          << i << " " << row;
        ++mapped;
      }
      first += kPieceDocs[i];
    }
    EXPECT_EQ(kDocs, mapped);
  }
}

TEST(PieceTest, MergedPiecesReadLikeFlushedSegment) {
  constexpr std::array<uint32_t, 5> kPieceDocs{1, 1, 37, 100, 161};
  constexpr uint32_t kDocs = 300;

  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    ::tests::IndexDir flushed_dir{TestEnv::MemoryRoot()};
    {
      auto flushed_writer = flushed_dir.Session();
      InsertDocs(flushed_writer, kDocs, 0, {}, paths);
      flushed_dir.Commit(flushed_writer);
    }
    const auto flushed = flushed_dir.Read();
    ASSERT_EQ(1, flushed.size());

    ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
    std::vector<WrittenSegment> pieces;
    uint32_t first = 0;
    for (const auto docs : kPieceDocs) {
      auto trx = piece_dir.Session();
      trx.SetHot(first + 1);
      InsertDocs(trx, docs, first, {}, paths);
      auto piece = trx.Seal();
      trx.Abort();
      ASSERT_NE(nullptr, piece.segment);
      pieces.push_back(std::move(piece));
      first += docs;
    }
    ASSERT_EQ(kDocs, first);

    ::tests::Reader source;
    source.Add(pieces);
    ::tests::IndexDir merged_dir{TestEnv::MemoryRoot()};
    const ::tests::IndexOptions options;
    MergeWriter writer{merged_dir.Directory(), options.Writer()};
    writer.Reset(source);
    const auto merged =
      writer.FlushPiece(NextSegmentId(merged_dir.SegmentIds()));
    ASSERT_NE(nullptr, merged.segment);
    ExpectSameSegment(flushed[0], merged.View(), paths);
    const auto files = merged_dir.Files().size();
    EXPECT_EQ(0, files);
  }
}

TEST(PieceTest, PieceStringsAreSharedWhenScannedAndOwnedWhenMerged) {
  constexpr field_id kLabel = 11;
  constexpr std::array<uint32_t, 2> kPieceDocs{37, 100};
  const auto label = [](uint32_t d) {
    return absl::StrCat(std::string(40, 'x'), d);
  };
  ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
  std::vector<WrittenSegment> pieces;
  uint64_t bytes = 0;
  uint32_t first = 0;
  for (const auto docs : kPieceDocs) {
    auto trx = piece_dir.Session();
    trx.SetHot(first + 1);
    for (uint32_t d = first; d != first + docs; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(doc, kLabel, duckdb::LogicalType::VARCHAR,
                                 duckdb::Value{label(d)});
      bytes += label(d).size();
    }
    auto piece = trx.Seal();
    trx.Abort();
    ASSERT_NE(nullptr, piece.segment);
    const auto& columns = piece.segment->Reader();
    const auto* column = columns.Column(kLabel);
    ASSERT_NE(nullptr, column);
    ReadContext ctx{columns};
    auto state = column->InitScan(ctx);
    duckdb::Vector values{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    column->Scan(state, values, docs);
    const auto& heap = values.GetBufferRef()->GetAuxiliaryData();
    ASSERT_TRUE(heap);
    EXPECT_TRUE(duckdb::ImmutableStrings::Certified(*heap));
    pieces.push_back(std::move(piece));
    first += docs;
  }

  ::tests::Reader source;
  source.Add(pieces);
  ::tests::IndexDir merged_dir{TestEnv::MemoryRoot()};
  const ::tests::IndexOptions options;
  MergeWriter writer{merged_dir.Directory(), options.Writer()};
  writer.Reset(source);
  const auto merged = writer.FlushPiece(NextSegmentId(merged_dir.SegmentIds()));
  ASSERT_NE(nullptr, merged.segment);
  const auto* column = merged.segment->Reader().Column(kLabel);
  ASSERT_NE(nullptr, column);
  EXPECT_LE(bytes, utils::downCast<HotColumnReader>(*column).Bytes());
}

TEST(PieceTest, MergedChunksWithoutStringsAddNoHeapToScans) {
  constexpr field_id kLabel = 11;
  constexpr field_id kOther = 12;
  constexpr uint32_t kLabeled = 10;
  constexpr uint32_t kUnlabeled = 3 * STANDARD_VECTOR_SIZE;
  ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
  std::vector<WrittenSegment> pieces;
  {
    auto trx = piece_dir.Session();
    trx.SetHot(1);
    for (uint32_t d = 0; d != kLabeled; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(doc, kLabel, duckdb::LogicalType::VARCHAR,
                                 duckdb::Value{absl::StrCat("x", d)});
    }
    auto piece = trx.Seal();
    trx.Abort();
    ASSERT_NE(nullptr, piece.segment);
    pieces.push_back(std::move(piece));
  }
  {
    auto trx = piece_dir.Session();
    trx.SetHot(kLabeled + 1);
    for (uint32_t d = 0; d != kUnlabeled; ++d) {
      auto doc = trx.Insert();
      ::tests::merge::WriteValue(doc, kOther, duckdb::LogicalType::BIGINT,
                                 duckdb::Value::BIGINT(d));
    }
    auto piece = trx.Seal();
    trx.Abort();
    ASSERT_NE(nullptr, piece.segment);
    ASSERT_EQ(nullptr, piece.segment->Reader().Column(kLabel));
    pieces.push_back(std::move(piece));
  }

  ::tests::Reader source;
  source.Add(pieces);
  ::tests::IndexDir merged_dir{TestEnv::MemoryRoot()};
  const ::tests::IndexOptions options;
  MergeWriter writer{merged_dir.Directory(), options.Writer()};
  writer.Reset(source);
  const auto merged = writer.FlushPiece(NextSegmentId(merged_dir.SegmentIds()));
  ASSERT_NE(nullptr, merged.segment);
  const auto& columns = merged.segment->Reader();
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

TEST(PieceTest, SealedPieceReadsLikeFlushedSegment) {
  constexpr uint32_t kDocs = 300;

  for (const bool paths : {false, true}) {
    SCOPED_TRACE(paths);
    ::tests::IndexDir flushed_dir{TestEnv::MemoryRoot()};
    {
      auto flushed_writer = flushed_dir.Session();
      InsertDocs(flushed_writer, kDocs, 0, {}, paths);
      flushed_dir.Commit(flushed_writer);
    }
    const auto flushed = flushed_dir.Read();
    ASSERT_EQ(1, flushed.size());
    const auto& expected = flushed[0];

    ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
    WrittenSegment sealed;
    {
      auto trx = piece_dir.Session();
      trx.SetHot(42);
      InsertDocs(trx, kDocs, 0, {}, paths);
      sealed = trx.Seal();
      trx.Abort();
    }
    ASSERT_NE(nullptr, sealed.segment);
    const auto piece_view = sealed.View();
    const auto* piece = &piece_view;
    EXPECT_EQ(42, piece->Id());
    EXPECT_EQ(expected.Docs(), piece->Docs());
    EXPECT_EQ(expected.LiveDocs(), piece->LiveDocs());

    const auto expected_ids = expected.FieldIds();
    const auto actual_ids = piece->FieldIds();
    ASSERT_EQ(std::vector<field_id>(expected_ids.begin(), expected_ids.end()),
              std::vector<field_id>(actual_ids.begin(), actual_ids.end()));
    for (const auto id : expected_ids) {
      const auto expected_fields = expected.Fields(id);
      const auto actual_fields = piece->Fields(id);
      ASSERT_EQ(expected_fields.size(), actual_fields.size());
      for (size_t i = 0; i != expected_fields.size(); ++i) {
        ExpectSameField(*expected_fields[i], *actual_fields[i]);
      }
    }

    const auto text =
      ::tests::FieldOrPath(expected.Base(), paths, kText, kTextPath);
    ASSERT_EQ(paths, field_limits::IsPath(text));
    const auto norm = expected.Fields(text).front()->meta().norm;
    ASSERT_TRUE(field_limits::valid(norm));
    auto expected_norms = expected.Norms(norm);
    auto actual_norms = piece->Norms(norm);
    ASSERT_NE(nullptr, expected_norms);
    ASSERT_NE(nullptr, actual_norms);
    for (doc_id_t doc = doc_limits::kMin; doc != kDocs; ++doc) {
      EXPECT_EQ(expected_norms->Get(doc), actual_norms->Get(doc));
    }
  }
}

TEST(PieceTest, APieceOfNoPiecesIsEmpty) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  const ::tests::IndexOptions options;
  MergeWriter writer{dir.Directory(), options.Writer()};
  EXPECT_EQ(nullptr,
            writer.FlushPiece(NextSegmentId(dir.SegmentIds())).segment);
}

TEST(PieceTest, AbortedPieceRemovesItsFiles) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  {
    auto trx = dir.Session();
    trx.SetHot(1);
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
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  for (uint64_t id = 1; id != 4; ++id) {
    auto trx = dir.Session();
    trx.SetHot(id);
    InsertDocs(trx, 1);
    const auto sealed = trx.Seal();
    trx.Abort();
    ASSERT_NE(nullptr, sealed.segment);
    const auto piece = sealed.View();
    EXPECT_EQ(id, piece.Id());
    EXPECT_EQ(1, piece.Docs());
    const auto fields = piece.Fields(kText);
    ASSERT_EQ(1, fields.size());
    const auto norm = fields.front()->meta().norm;
    auto norms = piece.Norms(norm);
    ASSERT_NE(nullptr, norms);
    EXPECT_EQ(3, norms->Get(doc_limits::kMin));
    const ReadContext context{piece.Base().Reader(), /*random_access=*/false};
    EXPECT_EQ(DEFAULT_BLOCK_ALLOC_SIZE, context.GetBlockAllocSize());
  }
}

TEST(PieceTest, FuzzyWalksPublishTheirDistanceFromTheStart) {
  constexpr uint32_t kDocs = 50;
  ::tests::IndexDir flushed_dir{TestEnv::MemoryRoot()};
  {
    auto flushed_writer = flushed_dir.Session();
    InsertDocs(flushed_writer, kDocs);
    flushed_dir.Commit(flushed_writer);
  }
  const auto flushed = flushed_dir.Read();
  ASSERT_EQ(1, flushed.size());

  ::tests::IndexDir piece_dir{TestEnv::MemoryRoot()};
  auto trx = piece_dir.Session();
  trx.SetHot(9);
  InsertDocs(trx, kDocs);
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto piece_view = sealed.View();
  const auto* piece = &piece_view;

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
  for (const auto unit : {TextUnit::Character, TextUnit::Byte}) {
    SCOPED_TRACE(testing::Message("unit ") << static_cast<int>(unit));
    const auto fuzzy = MakeLevenshteinAcceptor(
      description, kEmptyStringView<byte_type>,
      ViewCast<byte_type>(std::string_view{"cat1"}), unit);
    const auto prefix = MakeLevenshteinPrefixAcceptor(fuzzy);
    const auto expected = walk(*flushed[0].Fields(kKeyword).front(), *fuzzy);
    EXPECT_FALSE(expected.empty());
    EXPECT_EQ(expected, walk(*piece->Fields(kKeyword).front(), *fuzzy));
    const auto starting = walk(*flushed[0].Fields(kKeyword).front(), *prefix);
    EXPECT_FALSE(starting.empty());
    EXPECT_EQ(starting, walk(*piece->Fields(kKeyword).front(), *prefix));
  }
}

TEST(PieceTest, FuzzyWalksFindWhatWholeTermsMatch) {
  constexpr std::string_view kParts[]{
    "a", "b", "ab", "ba", "\xC3\xA9", "\xC3", "\x80", "\xF0\x9F\x98\x80",
  };
  std::mt19937 rng{7};
  const auto draw = [&](size_t least, size_t most) {
    std::string text;
    for (size_t n = least + rng() % (most - least + 1); n != 0; --n) {
      text += kParts[rng() % std::size(kParts)];
    }
    return text;
  };
  std::vector<ReplayToken> tokens(3000);
  for (auto& token : tokens) {
    token = {draw(1, 9), 1, 0, 0};
  }
  ReplayStream stream;
  stream.Reset(&tokens);
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto trx = dir.Session();
  trx.SetHot(1);
  {
    auto doc = trx.Insert();
    ASSERT_TRUE(::tests::InsertField(
      doc, ReplayField{kKeyword, kKeywordFeatures, &stream}));
  }
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto fields = sealed.View().Fields(kKeyword);
  ASSERT_EQ(1, fields.size());
  const auto& field = *fields.front();
  std::vector<std::string> terms;
  for (auto it = field.iterator(); it->next();) {
    terms.emplace_back(ViewCast<char>(it->value()));
  }
  ASSERT_LT(1000, terms.size());

  const std::shared_ptr<const RegexpAcceptor> patterns[]{
    std::make_shared<const RegexpAcceptor>(
      ViewCast<byte_type>(std::string_view{".*b"})),
  };
  size_t found = 0;
  size_t found_with_pattern = 0;
  const auto check = [&](const auto& acceptor) {
    using Matched = std::vector<std::pair<std::string, byte_type>>;
    Matched expected;
    for (const auto& term : terms) {
      byte_type distance{};
      if (acceptor.Matches(ViewCast<byte_type>(std::string_view{term}),
                           distance)) {
        expected.emplace_back(term, distance);
      }
    }
    Matched walked;
    auto it = field.iterator(acceptor);
    const auto* payload = irs::get<PayAttr>(*it);
    while (it->next()) {
      walked.emplace_back(ViewCast<char>(it->value()), payload->value[0]);
    }
    EXPECT_EQ(expected, walked);
    return walked.size();
  };
  for (size_t round = 0; round != 200; ++round) {
    const auto target = draw(0, 5);
    const auto prefix = draw(0, 2);
    const auto distance = static_cast<uint8_t>(round % 4);
    const bool transpositions = rng() % 2 == 0;
    const auto unit = rng() % 2 == 0 ? TextUnit::Character : TextUnit::Byte;
    SCOPED_TRACE(testing::Message("Target: '")
                 << target << "', prefix: '" << prefix << "', distance: "
                 << size_t{distance} << ", transpositions: " << transpositions
                 << ", unit: " << static_cast<int>(unit));
    const auto fuzzy = MakeLevenshteinAcceptor(
      DefaultPDP(distance, transpositions),
      ViewCast<byte_type>(std::string_view{prefix}),
      ViewCast<byte_type>(std::string_view{target}), unit);
    const auto check_both = [&]<typename A>(const std::shared_ptr<A>& any) {
      any->Visit([&]<typename Typed>(const Typed& typed) {
        const std::shared_ptr<const Typed> shared{any, &typed};
        found += check(typed);
        if (const auto dfa = FuzzyConjunctionOf<Typed>::Make(shared)) {
          found += check(*dfa);
        }
        found_with_pattern +=
          check(FuzzyConjunctionOf<Typed>{patterns, shared});
      });
    };
    check_both(fuzzy);
    check_both(MakeLevenshteinPrefixAcceptor(fuzzy));
  }
  EXPECT_LT(1000, found);
  EXPECT_LT(100, found_with_pattern);
}

TEST(PieceTest, SeeksAndRangesFollowTheSortedTerms) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto trx = dir.Session();
  trx.SetHot(7);
  InsertDocs(trx, 50);
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto fields = sealed.View().Fields(kKeyword);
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
  const std::vector<std::string> probes{terms[1], terms[1] + "-", terms[3]};
  field.LookupBatch(
    probes.size(),
    [&](size_t i) { return ViewCast<byte_type>(std::string_view{probes[i]}); },
    [&](size_t i, const PostingMeta& meta, TermReader::PositionsOf positions) {
      EXPECT_NE(0, meta.docs_count);
      EXPECT_EQ(
        field.LookupRecord(ViewCast<byte_type>(std::string_view{probes[i]}))
          .pos,
        positions());
      found.push_back(i);
    });
  EXPECT_EQ((std::vector<size_t>{0, 2}), found);

  const std::vector<std::string> keys{
    "",       terms.front(), terms.front(), terms[1],     terms[2],
    terms[3], terms[4],      between,       terms.back(), "zzz"};
  const auto key = [&](size_t i) {
    return ViewCast<byte_type>(std::string_view{keys[i]});
  };
  const auto hit = [&](size_t i, const PostingMeta& meta,
                       TermReader::PositionsOf positions) {
    ASSERT_TRUE(it->seek(key(i)));
    EXPECT_EQ(it->cookie(), meta);
    EXPECT_EQ(it->positions(), positions());
    found.push_back(i);
  };
  found.clear();
  field.LookupBatch(0, key, hit);
  EXPECT_TRUE(found.empty());
  field.LookupBatch(keys.size(), key, hit);
  EXPECT_EQ((std::vector<size_t>{1, 2, 3, 4, 5, 6, 8}), found);

  for (std::string_view start : terms) {
    for (std::string_view end : terms) {
      ASSERT_TRUE(it->seek(ViewCast<byte_type>(start)));
      const auto target = ViewCast<byte_type>(end);
      ASSERT_EQ(SeekResult::Found, it->seek_ge(target));
      EXPECT_EQ(target, it->value());
      EXPECT_EQ(field.Lookup(target), it->cookie());
    }
  }

  for (size_t first = 0; first != terms.size(); ++first) {
    for (size_t second = first; second + 1 != terms.size(); ++second) {
      const std::vector<std::string> jumps{terms[first], terms[second],
                                           terms[second] + "-", terms.back()};
      const auto jump = [&](size_t i) {
        return ViewCast<byte_type>(std::string_view{jumps[i]});
      };
      found.clear();
      field.LookupBatch(jumps.size(), jump,
                        [&](size_t i, const PostingMeta& meta,
                            TermReader::PositionsOf positions) {
                          EXPECT_EQ(field.Lookup(jump(i)), meta);
                          EXPECT_EQ(field.LookupRecord(jump(i)).pos,
                                    positions());
                          found.push_back(i);
                        });
      EXPECT_EQ((std::vector<size_t>{0, 1, 3}), found);
    }
  }
}

TEST(PieceTest, SeeksAmongMatchesFindTheirTerms) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto trx = dir.Session();
  trx.SetHot(7);
  InsertDocs(trx, 50);
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto fields = sealed.View().Fields(kKeyword);
  ASSERT_EQ(1, fields.size());
  const auto& field = *fields.front();
  const RegexpAcceptor even{
    ViewCast<byte_type>(std::string_view{"cat1?[02468]"})};
  std::vector<bstring> matches;
  for (auto it = field.iterator(even); it->next();) {
    matches.emplace_back(it->value());
  }
  ASSERT_EQ(9, matches.size());

  auto it = field.iterator(even);
  size_t found = 0;
  for (auto all = field.iterator(); all->next();) {
    const auto target = all->value();
    const auto expected = absl::c_lower_bound(matches, target);
    if (expected == matches.end()) {
      EXPECT_EQ(SeekResult::End, it->seek_ge(target));
      continue;
    }
    const bool match = bytes_view{*expected} == target;
    EXPECT_EQ(match ? SeekResult::Found : SeekResult::NotFound,
              it->seek_ge(target));
    EXPECT_EQ(bytes_view{*expected}, it->value());
    EXPECT_EQ(field.Lookup(*expected), it->cookie());
    EXPECT_EQ(match, it->seek(target));
    found += match ? 1 : 0;
  }
  EXPECT_EQ(matches.size(), found);
}

TEST(PieceTest, BatchesOverOneTermMatchSingleLookups) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto trx = dir.Session();
  trx.SetHot(7);
  InsertDocs(trx, 1);
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto fields = sealed.View().Fields(kKeyword);
  ASSERT_EQ(1, fields.size());
  const auto& field = *fields.front();
  ASSERT_EQ(1, field.size());
  const std::vector<std::string> keys{"", "cat", "cat0", "cat0", "cat00", "d"};
  const auto key = [&](size_t i) {
    return ViewCast<byte_type>(std::string_view{keys[i]});
  };
  for (size_t first = 0; first != keys.size(); ++first) {
    for (size_t last = first + 1; last <= keys.size(); ++last) {
      SCOPED_TRACE(testing::Message() << first << " to " << last);
      std::vector<PostingMeta> metas(last - first);
      field.LookupBatch(
        metas.size(), [&](size_t i) { return key(first + i); },
        [&](size_t i, const PostingMeta& meta, TermReader::PositionsOf) {
          metas[i] = meta;
        });
      for (size_t i = 0; i != metas.size(); ++i) {
        EXPECT_EQ(field.Lookup(key(first + i)), metas[i]);
        EXPECT_EQ(keys[first + i] == "cat0", metas[i].docs_count != 0);
      }
    }
  }
}

struct SampledKey {
  std::string before;
  std::string head;
  uint64_t terms = 0;

  bool operator==(const SampledKey&) const = default;
};

TEST(PieceTest, SampledKeysAreEvenlySpacedTerms) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto trx = dir.Session();
  trx.SetHot(7);
  InsertDocs(trx, 50);
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto fields = sealed.View().Fields(kKeyword);
  ASSERT_EQ(1, fields.size());
  const auto& field = *fields.front();
  std::vector<std::string> terms;
  for (auto it = field.iterator(); it->next();) {
    terms.emplace_back(ViewCast<char>(it->value()));
  }
  ASSERT_EQ(17, terms.size());
  struct Sampling {
    uint64_t step = 0;
    uint64_t offset = 0;
  };
  const Sampling samplings[]{{1, 0}, {4, 1}, {5, 0}, {17, 3}, {40, 0}};
  for (const auto& [step, offset] : samplings) {
    SCOPED_TRACE(testing::Message("step ") << step << " offset " << offset);
    std::vector<uint64_t> ranks{0};
    for (auto rank = offset == 0 ? step : offset; rank < terms.size();
         rank += step) {
      ranks.push_back(rank);
    }
    std::vector<SampledKey> expected;
    for (size_t i = 0; i != ranks.size(); ++i) {
      const auto end = i + 1 == ranks.size() ? terms.size() : ranks[i + 1];
      expected.emplace_back(ranks[i] == 0 ? std::string{} : terms[ranks[i] - 1],
                            terms[ranks[i]], end - ranks[i]);
    }
    std::vector<SampledKey> sampled;
    field.SampleKeys(
      step, offset, [&](bytes_view before, bytes_view head, uint64_t weight) {
        sampled.emplace_back(std::string{ViewCast<char>(before)},
                             std::string{ViewCast<char>(head)}, weight);
      });
    EXPECT_EQ(expected, sampled);
  }
}

TEST(PieceTest, TermsOfARangeAreCountedAndSampled) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto trx = dir.Session();
  trx.SetHot(7);
  InsertDocs(trx, 50);
  const auto sealed = trx.Seal();
  trx.Abort();
  ASSERT_NE(nullptr, sealed.segment);
  const auto fields = sealed.View().Fields(kKeyword);
  ASSERT_EQ(1, fields.size());
  const auto& field = *fields.front();
  std::vector<bstring> terms;
  for (auto it = field.iterator(); it->next();) {
    terms.emplace_back(it->value());
  }
  ASSERT_EQ(17, terms.size());
  const std::pair<bstring, bstring> ranges[]{
    {{}, {}},
    {terms[3], {}},
    {{}, terms[3]},
    {terms[2], terms[9]},
    {terms[2], terms[2]},
    {terms[9], terms[2]},
    {terms[16] + byte_type{1}, {}},
  };
  for (const auto& [from, to] : ranges) {
    const auto begin = absl::c_lower_bound(terms, from) - terms.begin();
    const auto end = to.empty()
                       ? std::ssize(terms)
                       : absl::c_lower_bound(terms, to) - terms.begin();
    SCOPED_TRACE(testing::Message("terms ") << begin << ".." << end);
    const auto count =
      static_cast<uint64_t>(std::max<ptrdiff_t>(end - begin, 0));
    EXPECT_EQ(count, field.CountTerms(from, to));
    for (const uint64_t runs : {1, 2, 64}) {
      SCOPED_TRACE(testing::Message("runs ") << runs);
      std::vector<bstring> sampled;
      field.SampleRuns(from, to, runs, [&](std::span<const bytes_view> run) {
        sampled.insert(sampled.end(), run.begin(), run.end());
        return true;
      });
      const auto every = runs == 1 ? std::min<uint64_t>(count, 16) : count;
      EXPECT_EQ((std::vector<bstring>{terms.begin() + begin,
                                      terms.begin() + begin + every}),
                sampled);
    }
  }
  size_t runs = 0;
  field.SampleRuns({}, {}, 64, [&](std::span<const bytes_view>) {
    ++runs;
    return false;
  });
  EXPECT_EQ(1, runs);
}

}  // namespace
