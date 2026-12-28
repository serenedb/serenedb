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

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <iresearch/analysis/numeric_terms.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/analysis/tokenizer_config.hpp>
#include <iresearch/analysis/typed_tokenizer_impl.hpp>
#include <iresearch/index/inverter/columnar_readers.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <limits>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "bound_config.hpp"
#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "mock_tokenizer.hpp"
#include "postings_cursor.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"
#include "token_sink_utils.hpp"
#include "typed_terms.hpp"

namespace {

using namespace irs;

duckdb::Allocator& DefaultMemory() {
  return duckdb::Allocator::DefaultAllocator();
}

template<typename T>
T BlockAt(T* const* blocks, uint64_t i) {
  return blocks[i >> ScatterScratch::kBlockShift]
               [i & ScatterScratch::kBlockMask];
}

bool FillSplitBatch(std::string_view text, size_t& cursor, TokenLayout layout,
                    TokenBatch& out) {
  auto alnum = [](char c) {
    return std::isalnum(static_cast<unsigned char>(c));
  };
  while (cursor < text.size()) {
    while (cursor < text.size() && !alnum(text[cursor])) {
      ++cursor;
    }
    if (cursor >= text.size()) {
      break;
    }
    const auto start = cursor;
    while (cursor < text.size() && alnum(text[cursor])) {
      ++cursor;
    }
    if (out.count == TokenBatch::kCapacity) {
      cursor = start;
      return true;
    }
    const auto i = out.count++;
    out.terms[i] = duckdb::string_t{text.data() + start,
                                    static_cast<uint32_t>(cursor - start)};
    if (layout == TokenLayout::TermsPosOffs) {
      out.offs_start[i] = static_cast<uint32_t>(start);
      out.offs_end[i] = static_cast<uint32_t>(cursor);
    }
  }
  return false;
}

bytes_view ToBytesView(std::string_view s) {
  return {reinterpret_cast<const byte_type*>(s.data()), s.size()};
}

bytes_view TermBytes(const ScatteredField& scattered, size_t rank) {
  return scattered.TermAt(rank).AsBytesView();
}

bool InvertKeyword(FieldInverter& field, doc_id_t doc, bytes_view value) {
  const duckdb::string_t v{reinterpret_cast<const char*>(value.data()),
                           static_cast<uint32_t>(value.size())};
  return field.InvertKeywords([&](auto&& emit) { emit(v, doc); });
}

TEST(TermViewTest, MakeTermViewMatchesDuckDbCtor) {
  for (const uint32_t size :
       {0u, 1u, 2u, 4u, 7u, 8u, 9u, 11u, 12u, 13u, 20u, 64u}) {
    std::string s(size, '\0');
    for (uint32_t i = 0; i < size; ++i) {
      s[i] = static_cast<char>('a' + (i % 26));
    }
    const auto ours = MakeTermView(std::string_view{s.data(), size});
    const duckdb::string_t theirs{s.data(), size};
    ASSERT_EQ(size, ours.GetSize()) << size;
    ASSERT_EQ(0, std::memcmp(&ours, &theirs, sizeof ours)) << "size=" << size;
  }
  const auto empty = MakeTermView(std::string_view{});
  const duckdb::string_t empty_ref{static_cast<const char*>(nullptr), 0};
  ASSERT_EQ(0, empty.GetSize());
  ASSERT_EQ(0, std::memcmp(&empty, &empty_ref, sizeof empty));
}

TEST(TermViewTest, MakeTermViewWithSlackMatchesDuckDbCtor) {
  std::string buf;
  for (uint32_t i = 0; i < 64; ++i) {
    buf += static_cast<char>('A' + (i % 26));
  }
  const char* end = buf.data() + buf.size();
  for (uint32_t size : {0u, 1u, 2u, 3u, 4u, 7u, 8u, 9u, 11u, 12u, 13u, 20u}) {
    for (uint32_t back : {0u, 1u, 4u, 11u, 12u, 13u, 40u}) {
      if (size + back > buf.size()) {
        continue;
      }
      const char* data = end - back - size;
      const auto ours = MakeTermView(data, size, end);
      const duckdb::string_t theirs{data, size};
      ASSERT_EQ(0, std::memcmp(&ours, &theirs, sizeof ours))
        << "size=" << size << " slack=" << back;
    }
  }
}

TEST(TermViewTest, MakeTermViewPaddedMatchesDuckDbCtor) {
  std::string buf;
  for (uint32_t i = 0; i < 64 + kTermViewSlack; ++i) {
    buf += static_cast<char>('a' + (i % 26));
  }
  for (uint32_t size = 0; size <= 64; ++size) {
    for (uint32_t off : {0u, 1u, 5u, 13u}) {
      const char* data = buf.data() + off;
      const auto ours =
        MakeTermViewPadded(reinterpret_cast<const byte_type*>(data), size);
      const duckdb::string_t theirs{data, size};
      ASSERT_EQ(0, std::memcmp(&ours, &theirs, sizeof ours))
        << "size=" << size << " off=" << off;
    }
  }
}

TEST(TermViewTest, CaseConvertTermViewAsciiMatchesAbsl) {
  for (uint32_t size = 0; size <= duckdb::string_t::INLINE_LENGTH; ++size) {
    std::string s(size, 'q');
    std::string folded(size, '\0');
    const uint32_t at_max = size == 0 ? 0 : size - 1;
    for (uint32_t at = 0; at <= at_max; ++at) {
      for (int c = 0; c < 256; ++c) {
        if (size != 0) {
          s[at] = static_cast<char>(c);
        }
        const auto view = MakeTermView(std::string_view{s.data(), size});

        absl::ascii_internal::AsciiStrToLower(folded.data(), s.data(), size);
        duckdb::string_t lower_ref{folded.data(), size};
        auto ours = analysis::casing::CaseConvertTermViewAscii<true>(view);
        ASSERT_EQ(0, std::memcmp(&ours, &lower_ref, sizeof ours))
          << "size=" << size << " at=" << at << " c=" << c;

        absl::ascii_internal::AsciiStrToUpper(folded.data(), s.data(), size);
        duckdb::string_t upper_ref{folded.data(), size};
        ours = analysis::casing::CaseConvertTermViewAscii<false>(view);
        ASSERT_EQ(0, std::memcmp(&ours, &upper_ref, sizeof ours))
          << "size=" << size << " at=" << at << " c=" << c;

        if (size == 0) {
          break;
        }
      }
      s[at] = 'q';
    }
  }
}

TEST(InverterTermDictionaryTest, ResolveDedupIntern) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  TermDictionary dict{arena};

  const auto id0 = dict.Insert(MakeTermView("quick"));
  const auto id1 = dict.Insert(MakeTermView("brown"));
  const auto id2 = dict.Insert(MakeTermView("quick"));
  ASSERT_EQ(id0, id2);
  ASSERT_NE(id0, id1);
  ASSERT_EQ(2, dict.Size());

  const std::string long_term(100000, 'x');
  const auto id3 = dict.Insert(MakeTermView(long_term));
  const auto& interned = dict.Entries()[id3];
  ASSERT_EQ(
    ToBytesView(long_term),
    irs::bytes_view(reinterpret_cast<const irs::byte_type*>(interned.GetData()),
                    interned.GetSize()));
  ASSERT_EQ(3, dict.Size());
}

TEST(InverterPostingLogTest, RunMerging) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  PostingLog<TokenLayout::TermsPos> log{arena};

  log.PushOne(1, 0, 1);
  log.PushOne(1, 1, 2);
  log.PushOne(2, 0, 1);
  log.PushOne(5, 1, 1);
  log.PushOne(20, 0, 1);

  const auto runs = log.Runs();
  ASSERT_EQ(2, runs.size());
  EXPECT_EQ(1, runs[0].first_doc);
  EXPECT_EQ(5, runs[0].ndocs);
  EXPECT_EQ(20, runs[1].first_doc);
  EXPECT_EQ(1, runs[1].ndocs);

  ASSERT_EQ(6, log.DocTokens().Size());
  std::vector<uint32_t> doc_tokens;
  LogColumn::Cursor cursor{log.DocTokens()};
  for (;;) {
    const auto span = cursor.Next();
    if (span.empty()) {
      break;
    }
    doc_tokens.insert(doc_tokens.end(), span.begin(), span.end());
  }
  EXPECT_EQ(2, doc_tokens[0]);
  EXPECT_EQ(1, doc_tokens[1]);
  EXPECT_EQ(0, doc_tokens[2]);
  EXPECT_EQ(0, doc_tokens[3]);
  EXPECT_EQ(1, doc_tokens[4]);
  EXPECT_EQ(1, doc_tokens[5]);
  EXPECT_EQ(5, log.Size());
}

TEST(InverterPostingLogTest, RunBridgingKnee) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  PostingLog<TokenLayout::Terms> log{arena};

  log.PushOne(1, 0);
  log.PushOne(9, 0);
  log.PushOne(18, 0);

  const auto runs = log.Runs();
  ASSERT_EQ(2, runs.size());
  EXPECT_EQ(1, runs[0].first_doc);
  EXPECT_EQ(9, runs[0].ndocs);
  EXPECT_EQ(18, runs[1].first_doc);
  EXPECT_EQ(1, runs[1].ndocs);
  ASSERT_EQ(10, log.DocTokens().Size());
  EXPECT_EQ(3, log.Size());
}

TEST(InverterPackedColumnTest, RoundtripAcrossSeals) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  PackedU32Column col{arena};
  std::vector<uint32_t> expect;
  uint32_t state = 12345;
  auto next = [&] {
    state = state * 1664525u + 1013904223u;
    return state;
  };
  auto verify = [&] {
    ASSERT_EQ(expect.size(), col.Size());
    PackedU32Column::Cursor cursor{col};
    size_t i = 0;
    for (;;) {
      const auto span = cursor.Next();
      if (span.empty()) {
        break;
      }
      for (const auto v : span) {
        ASSERT_EQ(expect[i], v) << "at " << i;
        ++i;
      }
    }
    ASSERT_EQ(expect.size(), i);
  };

  for (size_t i = 0; i < 10; ++i) {
    const auto v = next() & 0xF;
    col.Push(v);
    expect.push_back(v);
  }
  verify();

  uint32_t bulk[333];
  for (size_t r = 0; r < 4; ++r) {
    for (auto& v : bulk) {
      v = next();
      expect.push_back(v);
    }
    col.PushN(bulk, 333);
  }
  for (size_t i = 0; i < 3000; ++i) {
    const auto v = next();
    col.Push(v);
    expect.push_back(v);
  }
  verify();
}

TEST(InverterPackedColumnTest, StartsSmallAndGrowsToAFullBlock) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  PackedU32Column col{arena};
  col.Push(0);
  EXPECT_LE(arena.SizeInBytes(), 32 * sizeof(uint32_t));
  for (uint32_t size = 1; size != 2100; ++size) {
    ASSERT_EQ(size, col.Size());
    ASSERT_EQ(size - 1, col.Back());
    if (size % 16 <= 1) {
      uint32_t expected = 0;
      PackedU32Column::Cursor cursor{col};
      for (auto values = cursor.Next(); !values.empty();
           values = cursor.Next()) {
        for (const auto value : values) {
          ASSERT_EQ(expected++, value) << size;
        }
      }
      ASSERT_EQ(size, expected);
    }
    col.Push(size);
  }
}

TEST(InverterPackedColumnTest, SequentialIdsSharedArena) {
  duckdb::ArenaAllocator arena{duckdb::Allocator::DefaultAllocator()};
  PackedU32Column ids{arena};
  PackedU32Column unused{arena};
  std::vector<uint32_t> expect;
  uint32_t buf[1024];
  uint32_t v = 0;
  for (const size_t n : {size_t{1024}, size_t{1024}, size_t{952}}) {
    for (size_t i = 0; i < n; ++i) {
      buf[i] = v;
      expect.push_back(v++);
    }
    ids.PushN(buf, n);
  }
  ASSERT_EQ(expect.size(), ids.Size());
  PackedU32Column::Cursor cursor{ids};
  size_t i = 0;
  for (;;) {
    const auto span = cursor.Next();
    if (span.empty()) {
      break;
    }
    for (const auto x : span) {
      ASSERT_EQ(expect[i], x) << "at " << i;
      ++i;
    }
  }
  ASSERT_EQ(expect.size(), i);
}

struct ExpectedPosting {
  doc_id_t doc;
  uint32_t freq;
  std::vector<uint32_t> positions;
  std::vector<std::pair<uint32_t, uint32_t>> offsets;
};

doc_id_t RowDoc(const ScatteredField& scattered, uint64_t k) {
  return BlockAt(scattered.DocBlocks(), k);
}

struct ReadPosting {
  doc_id_t doc;
  uint32_t freq = 0;
  std::vector<uint32_t> positions;
  std::vector<std::pair<uint32_t, uint32_t>> offsets;
};

std::vector<ReadPosting> ReadTermPostings(const ScatteredField& scattered,
                                          size_t rank, IndexFeatures features) {
  const bool want_pos =
    (features & (IndexFeatures::Freq | IndexFeatures::Pos)) ==
    (IndexFeatures::Freq | IndexFeatures::Pos);
  const bool want_offs =
    want_pos && (features & IndexFeatures::Offs) == IndexFeatures::Offs;
  std::vector<ReadPosting> out;
  const auto end = scattered.TermEnd(rank);
  for (auto k = scattered.TermBegin(rank); k != end;) {
    ReadPosting p{RowDoc(scattered, k)};
    do {
      ++p.freq;
      if (want_pos) {
        p.positions.push_back(BlockAt(scattered.PosBlocks(), k));
      }
      if (want_offs) {
        p.offsets.emplace_back(BlockAt(scattered.OffsStartBlocks(), k),
                               BlockAt(scattered.OffsEndBlocks(), k));
      }
      ++k;
    } while (k != end && RowDoc(scattered, k) == p.doc);
    out.push_back(std::move(p));
  }
  return out;
}

void AssertField(const FieldInverter& field, duckdb::Allocator& mem,
                 const std::vector<std::string>& expected_terms,
                 const std::vector<std::vector<ExpectedPosting>>& expected) {
  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(field);

  ASSERT_EQ(expected_terms.size(), scattered.TermCount());
  const auto features = field.Meta().index_features;
  const bool has_freq = (features & IndexFeatures::Freq) == IndexFeatures::Freq;
  const bool has_pos = (features & IndexFeatures::Pos) == IndexFeatures::Pos;

  for (size_t term_idx = 0; term_idx < expected_terms.size(); ++term_idx) {
    EXPECT_EQ(ToBytesView(expected_terms[term_idx]),
              TermBytes(scattered, term_idx));
    const auto got = ReadTermPostings(scattered, term_idx, features);
    ASSERT_EQ(expected[term_idx].size(), got.size());
    for (size_t i = 0; i < got.size(); ++i) {
      const auto& exp = expected[term_idx][i];
      ASSERT_EQ(exp.doc, got[i].doc);
      if (has_freq) {
        EXPECT_EQ(exp.freq, got[i].freq);
      }
      if (has_pos && !exp.positions.empty()) {
        ASSERT_EQ(exp.positions, got[i].positions);
        for (size_t p = 0; p < exp.offsets.size(); ++p) {
          ASSERT_LT(p, got[i].offsets.size());
          EXPECT_EQ(exp.offsets[p], got[i].offsets[p]);
        }
      }
    }
  }
}

TEST(InverterPipelineTest, KernelToPostings) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  const auto features =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  auto* field = inv.Emplace(42, StringLayout::kStrings, features);
  ASSERT_NE(nullptr, field);

  auto batch = std::make_unique<TokenBatch>();
  const std::vector<std::string> docs = {
    "quick brown fox",
    "the quick fox",
    "fox fox brown",
  };
  doc_id_t doc = doc_limits::kMin;
  for (const auto& text : docs) {
    bool more;
    size_t cursor = 0;
    do {
      batch->count = 0;
      more = FillSplitBatch(text, cursor, TokenLayout::TermsPosOffs, *batch);
      ASSERT_TRUE(::tests::InvertTokens(*field, doc, *batch, !more));
    } while (more);
    ++doc;
  }

  const auto d = doc_limits::kMin;
  AssertField(*field, mem, {"brown", "fox", "quick", "the"},
              {
                {{d, 1, {2}, {{6, 11}}}, {d + 2, 1, {3}, {{8, 13}}}},
                {{d, 1, {3}, {{12, 15}}},
                 {d + 1, 1, {3}, {{10, 13}}},
                 {d + 2, 2, {1, 2}, {{0, 3}, {4, 7}}}},
                {{d, 1, {1}, {{0, 5}}}, {d + 1, 1, {2}, {{4, 9}}}},
                {{d + 1, 1, {1}, {{0, 3}}}},
              });
}

TEST(InverterPipelineTest, KeywordMultiValue) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  const auto features = IndexFeatures::Freq | IndexFeatures::Pos;
  auto* field = inv.Emplace(7, StringLayout::kStrings, features);

  const auto d = doc_limits::kMin;
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("red")));
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("green")));
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("red")));
  ASSERT_TRUE(InvertKeyword(*field, d + 1, ToBytesView("green")));

  AssertField(*field, mem, {"green", "red"},
              {
                {{d, 1, {2}, {}}, {d + 1, 1, {1}, {}}},
                {{d, 2, {1, 3}, {}}},
              });
}

std::vector<doc_id_t> Rows(const auto& docs) {
  std::vector<doc_id_t> rows;
  doc_id_t block[doc_limits::kBlockSize];
  DocRangesCursor cursor{docs};
  while (const auto n = cursor.NextDocs(block, nullptr)) {
    rows.insert(rows.end(), block, block + n);
  }
  return rows;
}

TEST(InverterPipelineTest, KeywordBlockUvfDictionary) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  const auto features = IndexFeatures::Freq;

  duckdb::Vector vec{duckdb::LogicalType::VARCHAR};
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  slots[0] = duckdb::string_t{"red", 3};
  slots[1] = duckdb::string_t{"green", 5};
  duckdb::FlatVector::ValidityMutable(vec).SetInvalid(2);
  duckdb::SelectionVector sel{6};
  sel.set_index(0, 0);
  sel.set_index(1, 1);
  sel.set_index(2, 2);
  sel.set_index(3, 1);
  sel.set_index(4, 0);
  sel.set_index(5, 2);
  vec.Slice(sel, 6);
  duckdb::UnifiedVectorFormat fmt;
  vec.ToUnifiedFormat(fmt);
  ASSERT_NE(duckdb::FlatVector::IncrementalSelectionVector(), fmt.sel);

  const doc_id_t d = 10;
  auto* field = inv.Emplace(7, StringLayout::kStrings, features);
  ASSERT_NE(nullptr, field);
  ASSERT_TRUE(field->InvertKeywordBlock(fmt, 6, d));

  const std::vector<std::vector<ExpectedPosting>> expected = {
    {{d + 1, 1, {}, {}}, {d + 3, 1, {}, {}}},
    {{d, 1, {}, {}}, {d + 4, 1, {}, {}}},
  };
  AssertField(*field, mem, {"green", "red"}, expected);

  auto* oracle = inv.Emplace(8, StringLayout::kStrings, features);
  ASSERT_NE(nullptr, oracle);
  const duckdb::string_t terms[] = {
    {"red", 3}, {"green", 5}, {"green", 5}, {"red", 3}};
  const doc_id_t docs[] = {d, d + 1, d + 3, d + 4};
  ASSERT_TRUE(oracle->InvertKeywords([&](auto&& emit) {
    for (size_t i = 0; i < std::size(docs); ++i) {
      emit(terms[i], docs[i]);
    }
  }));
  AssertField(*oracle, mem, {"green", "red"}, expected);

  auto nulls = inv.Docs(9, DictLayout::String);
  nulls.PushNulls(fmt, 6, d);
  EXPECT_EQ((std::vector<doc_id_t>{d + 2, d + 5}),
            Rows(nulls.Of(DictMember::Nulls)));
}

void AssertSameScatter(const FieldInverter& a, const FieldInverter& b,
                       duckdb::Allocator& mem,
                       const DocOrder& order_of_b = {}) {
  ScatterScratch sca;
  ScatteredField sa{mem, sca};
  sa.Reset(a);
  ScatterScratch scb;
  ScatteredField sb{mem, scb};
  sb.Reset(b, order_of_b);

  ASSERT_EQ(sa.Field().Layout(), sb.Field().Layout());
  ASSERT_EQ(sa.TermCount(), sb.TermCount());
  const auto nterms = sa.TermCount();
  if (nterms == 0) {
    return;
  }
  for (size_t r = 0; r < nterms; ++r) {
    ASSERT_EQ(sa.TermAt(r), sb.TermAt(r));
    ASSERT_EQ(sa.TermBegin(r), sb.TermBegin(r));
    ASSERT_EQ(sa.TermEnd(r), sb.TermEnd(r));
  }
  const auto nocc = sa.TermEnd(nterms - 1);
  for (uint64_t k = 0; k < nocc; ++k) {
    ASSERT_EQ(RowDoc(sa, k), RowDoc(sb, k));
  }
  if (sa.Field().Layout() != TokenLayout::Terms) {
    for (uint64_t k = 0; k < nocc; ++k) {
      ASSERT_EQ(BlockAt(sa.PosBlocks(), k), BlockAt(sb.PosBlocks(), k));
    }
  }
  if (sa.Field().Layout() == TokenLayout::TermsPosOffs) {
    for (uint64_t k = 0; k < nocc; ++k) {
      ASSERT_EQ(BlockAt(sa.OffsStartBlocks(), k),
                BlockAt(sb.OffsStartBlocks(), k));
      ASSERT_EQ(BlockAt(sa.OffsEndBlocks(), k), BlockAt(sb.OffsEndBlocks(), k));
    }
  }
}

TEST(InverterColumnKeywordTest, MatchesPerValue) {
  constexpr size_t kDistinct = TermDictionary::kBatch * 6;
  constexpr size_t kDocs = TermDictionary::kBatch * 10;
  std::vector<std::string> vals;
  vals.reserve(kDocs);
  for (size_t i = 0; i < kDocs; ++i) {
    vals.push_back("cat_" + std::to_string(i % kDistinct));
  }

  for (const auto features :
       {IndexFeatures::Freq, IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    auto& mem = DefaultMemory();
    FieldsInverter inv_ref{mem};
    FieldsInverter inv_col{mem};
    auto* ref = inv_ref.Emplace(1, StringLayout::kStrings, features);
    auto* col = inv_col.Emplace(1, StringLayout::kStrings, features);

    for (size_t i = 0; i < kDocs; ++i) {
      ASSERT_TRUE(InvertKeyword(
        *ref, i,
        bytes_view{reinterpret_cast<const byte_type*>(vals[i].data()),
                   vals[i].size()}));
    }

    duckdb::Vector vec{duckdb::LogicalType::VARCHAR, kDocs};
    auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
    for (size_t i = 0; i < kDocs; ++i) {
      slots[i] =
        duckdb::string_t{vals[i].data(), static_cast<uint32_t>(vals[i].size())};
    }
    duckdb::UnifiedVectorFormat fmt;
    vec.ToUnifiedFormat(fmt);
    ASSERT_TRUE(col->InvertKeywordBlock(fmt, static_cast<uint32_t>(kDocs),
                                        doc_limits::kMin));

    ASSERT_EQ(ref->Dictionary().Size(), col->Dictionary().Size());
    ASSERT_EQ(ref->Log().Size(), col->Log().Size());
    AssertSameScatter(*ref, *col, mem);
  }
}

TEST(InverterOneToOneTest, MatchesGeneralPath) {
  constexpr size_t kDocs = 2500;
  std::vector<std::string> vals;
  vals.reserve(kDocs);
  for (size_t i = 0; i < kDocs; ++i) {
    vals.push_back("tok_" + std::to_string(i % 700));
  }

  for (const auto features :
       {IndexFeatures::Freq, IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    for (const bool dense : {true, false}) {
      auto& mem = DefaultMemory();
      FieldsInverter inv_fast{mem};
      FieldsInverter inv_gen{mem};
      auto* fast = inv_fast.Emplace(1, StringLayout::kStrings, features);
      auto* gen = inv_gen.Emplace(1, StringLayout::kStrings, features);
      fast->Configure({.unique = true, .explicit_pos = !dense});
      gen->Configure({.explicit_pos = !dense});

      auto batch = std::make_unique<TokenBatch>();
      std::vector<DocRun> runs;
      size_t i = 0;
      while (i < kDocs) {
        const size_t n = std::min(TokenBatch::kCapacity, kDocs - i);
        batch->count = static_cast<uint32_t>(n);
        runs.clear();
        for (size_t j = 0; j < n; ++j) {
          const auto& v = vals[i + j];
          batch->terms[j] =
            duckdb::string_t{v.data(), static_cast<uint32_t>(v.size())};
          if (!dense) {
            batch->pos[j] = 1;
          }
          batch->offs_start[j] = 0;
          batch->offs_end[j] = static_cast<uint32_t>(v.size());
          const doc_id_t doc = i + j;
          runs.push_back({doc, 1});
        }
        ASSERT_TRUE(fast->InvertBlock(*batch, {{runs}}));
        ASSERT_TRUE(gen->InvertBlock(*batch, {{runs}}));
        i += n;
      }
      ASSERT_EQ(gen->Dictionary().Size(), fast->Dictionary().Size());
      ASSERT_EQ(gen->Log().Size(), fast->Log().Size());
      AssertSameScatter(*gen, *fast, mem);
    }
  }
}

TEST(InverterScatterTest, PresortedKeysTieBreak) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings, IndexFeatures::Freq);

  const std::array<std::string_view, 4> vals{"aaaaaaaa2", "aaaaaaaa10",
                                             "aaaaaaaa1", "aaaaaaab"};
  doc_id_t doc = doc_limits::kMin;
  for (const auto v : vals) {
    ASSERT_TRUE(InvertKeyword(*field, doc++, ToBytesView(v)));
  }

  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(*field);
  ASSERT_EQ(4, scattered.TermCount());
  ASSERT_EQ(ToBytesView("aaaaaaaa1"), TermBytes(scattered, 0));
  ASSERT_EQ(ToBytesView("aaaaaaaa10"), TermBytes(scattered, 1));
  ASSERT_EQ(ToBytesView("aaaaaaaa2"), TermBytes(scattered, 2));
  ASSERT_EQ(ToBytesView("aaaaaaab"), TermBytes(scattered, 3));
}

TEST(InverterScatterTest, SharedPrefixRekeyOrder) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings, IndexFeatures::Freq);

  const std::array<std::string_view, 6> vals{
    "http://example.com/products/42", "http://example.com/about",
    "http://example.com/products/7",  "http://example.com/",
    "http://example.com/zzz",         "http://example.com/products/41"};
  doc_id_t doc = doc_limits::kMin;
  for (const auto v : vals) {
    ASSERT_TRUE(InvertKeyword(*field, doc++, ToBytesView(v)));
  }

  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(*field);
  ASSERT_EQ(6, scattered.TermCount());
  ASSERT_EQ(ToBytesView("http://example.com/"), TermBytes(scattered, 0));
  ASSERT_EQ(ToBytesView("http://example.com/about"), TermBytes(scattered, 1));
  ASSERT_EQ(ToBytesView("http://example.com/products/41"),
            TermBytes(scattered, 2));
  ASSERT_EQ(ToBytesView("http://example.com/products/42"),
            TermBytes(scattered, 3));
  ASSERT_EQ(ToBytesView("http://example.com/products/7"),
            TermBytes(scattered, 4));
  ASSERT_EQ(ToBytesView("http://example.com/zzz"), TermBytes(scattered, 5));
}

TEST(InverterScatterTest, RekeyPrefixTermRanksFirst) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings, IndexFeatures::Freq);

  const std::array<std::string_view, 3> vals{
    "aaaaaaaabbbbbbbbY", "aaaaaaaabbbbbbbb", "aaaaaaaabbbbbbbbX"};
  doc_id_t doc = doc_limits::kMin;
  for (const auto v : vals) {
    ASSERT_TRUE(InvertKeyword(*field, doc++, ToBytesView(v)));
  }

  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(*field);
  ASSERT_EQ(3, scattered.TermCount());
  ASSERT_EQ(ToBytesView("aaaaaaaabbbbbbbb"), TermBytes(scattered, 0));
  ASSERT_EQ(ToBytesView("aaaaaaaabbbbbbbbX"), TermBytes(scattered, 1));
  ASSERT_EQ(ToBytesView("aaaaaaaabbbbbbbbY"), TermBytes(scattered, 2));
}

TEST(InverterScatterTest, SortedEqualKeyOutOfOrderResorts) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings, IndexFeatures::Freq);

  const std::array<std::string_view, 3> vals{"za_anchor", "zz_abcdefgh_2",
                                             "zz_abcdefgh_1"};
  doc_id_t doc = doc_limits::kMin;
  for (const auto v : vals) {
    ASSERT_TRUE(InvertKeyword(*field, doc++, ToBytesView(v)));
  }

  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(*field);
  ASSERT_EQ(3, scattered.TermCount());
  ASSERT_EQ(ToBytesView("za_anchor"), TermBytes(scattered, 0));
  ASSERT_EQ(ToBytesView("zz_abcdefgh_1"), TermBytes(scattered, 1));
  ASSERT_EQ(ToBytesView("zz_abcdefgh_2"), TermBytes(scattered, 2));
}

TEST(InverterScatterTest, KeyWidthAndBytesOfLiveTerms) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  ColumnarTermReader reader;
  const auto check = [&](const FieldInverter& field, uint32_t width,
                         uint64_t bytes) {
    scattered.Reset(field);
    reader.Reset(scattered);
    EXPECT_EQ(width, scattered.KeyWidth());
    EXPECT_EQ(bytes, scattered.TermBytes());
    EXPECT_EQ(width, reader.key_width);
  };
  const auto keywords = [&](field_id id,
                            std::span<const std::string_view> vals) {
    auto* field = inv.Emplace(id, StringLayout::kStrings,
                              IndexFeatures::Freq | IndexFeatures::Pos);
    for (const auto v : vals) {
      EXPECT_TRUE(InvertKeyword(*field, doc_limits::kMin, ToBytesView(v)));
    }
    EXPECT_TRUE(field->Log().Size() != 0);
    return field;
  };

  const std::string_view sorted[]{"pk_00000001", "pk_00000002", "pk_00000010"};
  check(*keywords(1, sorted), 11, 33);
  const std::string_view mixed[]{"red", "green", "red"};
  check(*keywords(2, mixed), 0, 8);
  const std::string_view descending[]{"pk_00000010", "pk_00000002",
                                      "pk_00000001"};
  check(*keywords(3, descending), 11, 33);
  const std::string_view fixed[]{"abc", "xyz", "abc"};
  check(*keywords(4, fixed), 3, 6);
}

DocOrder OrderOf(std::span<const uint32_t> new2old) {
  DocOrder order;
  order.new2old.assign(new2old.begin(), new2old.end());
  order.old2doc.resize(new2old.size());
  for (uint32_t row = 0; row != new2old.size(); ++row) {
    order.old2doc[new2old[row]] = row;
  }
  return order;
}

void AssertRemappedKeys(std::span<const std::string> vals,
                        std::span<const uint32_t> new2old) {
  auto& mem = DefaultMemory();
  FieldsInverter inv_old{mem};
  FieldsInverter inv_new{mem};
  auto* old_field =
    inv_old.Emplace(1, StringLayout::kStrings, IndexFeatures::Freq);
  auto* new_field =
    inv_new.Emplace(1, StringLayout::kStrings, IndexFeatures::Freq);
  for (uint32_t row = 0; row != vals.size(); ++row) {
    ASSERT_TRUE(InvertKeyword(*old_field, row, ToBytesView(vals[row])));
    ASSERT_TRUE(
      InvertKeyword(*new_field, row, ToBytesView(vals[new2old[row]])));
  }

  ScatterScratch remapped_scratch;
  ScatteredField remapped{mem, remapped_scratch};
  remapped.Reset(*old_field, OrderOf(new2old));
  ScatterScratch expected_scratch;
  ScatteredField expected{mem, expected_scratch};
  expected.Reset(*new_field);

  ASSERT_EQ(expected.TermCount(), remapped.TermCount());
  for (size_t r = 0; r != expected.TermCount(); ++r) {
    ASSERT_EQ(TermBytes(expected, r), TermBytes(remapped, r)) << r;
    ASSERT_EQ(expected.TermBegin(r), remapped.TermBegin(r)) << r;
    ASSERT_EQ(expected.TermEnd(r), remapped.TermEnd(r)) << r;
  }
  for (uint64_t k = 0; k != new2old.size(); ++k) {
    ASSERT_EQ(RowDoc(expected, k), RowDoc(remapped, k)) << k;
  }
}

std::vector<uint32_t> Shuffled(size_t n, uint64_t seed) {
  std::vector<uint32_t> order(n);
  std::iota(order.begin(), order.end(), uint32_t{0});
  std::mt19937_64 rng{seed};
  std::ranges::shuffle(order, rng);
  return order;
}

TEST(InverterScatterTest, RemapSortedUniqueKeys) {
  std::vector<std::string> vals;
  for (size_t i = 0; i != 3000; ++i) {
    vals.push_back(absl::StrCat("pk_", absl::Dec(i, absl::kZeroPad8)));
  }
  AssertRemappedKeys(vals, Shuffled(vals.size(), 1));
}

TEST(InverterScatterTest, RemapShuffledUniqueKeys) {
  std::vector<std::string> vals;
  for (const auto i : Shuffled(3000, 2)) {
    vals.push_back(absl::StrCat("pk_", absl::Dec(i, absl::kZeroPad8)));
  }
  AssertRemappedKeys(vals, Shuffled(vals.size(), 3));
}

TEST(InverterScatterTest, RemapFoldedDuplicateKeys) {
  std::vector<std::string> vals;
  for (const auto i : Shuffled(3000, 4)) {
    vals.push_back(absl::StrCat("pk_", absl::Dec(i % 700, absl::kZeroPad8)));
  }
  AssertRemappedKeys(vals, Shuffled(vals.size(), 5));
}

TEST(InverterScatterTest, RemapTermsThatRepeatInADocument) {
  std::mt19937_64 rng{6};
  auto& mem = DefaultMemory();
  auto batch = std::make_unique<TokenBatch>();
  for (const uint32_t docs : {40, 3000, 70000}) {
    std::vector<std::string> texts(docs);
    for (auto& text : texts) {
      for (size_t words = 1 + rng() % 12; words != 0; --words) {
        const auto pick = rng() % 100;
        absl::StrAppend(&text, pick < 70   ? "often "
                               : pick < 95 ? "some "
                               : pick < 99 ? "few "
                                           : "rare ");
      }
    }
    std::vector<uint32_t> falling(docs);
    std::iota(falling.rbegin(), falling.rend(), uint32_t{0});
    for (const auto& new2old : {falling, Shuffled(docs, docs)}) {
      for (const auto features :
           {IndexFeatures::Freq | IndexFeatures::Pos,
            IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
        SCOPED_TRACE(absl::StrCat("docs ", docs, ", first ", new2old[0],
                                  ", features ", static_cast<int>(features)));
        FieldsInverter inv_old{mem};
        FieldsInverter inv_new{mem};
        auto* old_field = inv_old.Emplace(1, StringLayout::kStrings, features);
        auto* new_field = inv_new.Emplace(1, StringLayout::kStrings, features);
        const auto invert = [&](FieldInverter& field, uint32_t row,
                                const std::string& text) {
          size_t cursor = 0;
          batch->count = 0;
          ASSERT_FALSE(FillSplitBatch(text, cursor, field.Layout(), *batch));
          ASSERT_TRUE(::tests::InvertTokens(field, row, *batch, true));
        };
        for (uint32_t row = 0; row != docs; ++row) {
          ASSERT_NO_FATAL_FAILURE(invert(*old_field, row, texts[row]));
          ASSERT_NO_FATAL_FAILURE(invert(*new_field, row, texts[new2old[row]]));
        }
        ASSERT_NO_FATAL_FAILURE(
          AssertSameScatter(*new_field, *old_field, mem, OrderOf(new2old)));
      }
    }
  }
}

size_t ReorderBytes(const ScatterScratch& scratch) {
  return scratch.sorted_docs.Bytes() + scratch.sorted_positions.Bytes() +
         scratch.sorted_occurrences.Bytes();
}

TEST(InverterScatterTest, RemapScratchStaysWithinItsBound) {
  constexpr uint32_t kDocs = 70000;
  std::vector<uint32_t> new2old(kDocs);
  for (uint32_t row = 0; row != kDocs; ++row) {
    new2old[row] = kDocs - 1 - row;
  }
  const auto order = MakeDocOrder(std::move(new2old));
  for (const auto features :
       {IndexFeatures::Freq, IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    auto& mem = DefaultMemory();
    FieldsInverter inv{mem};
    auto* field = inv.Emplace(1, StringLayout::kStrings, features);
    auto batch = std::make_unique<TokenBatch>();
    for (uint32_t row = 0; row != kDocs; ++row) {
      size_t cursor = 0;
      batch->count = 0;
      FillSplitBatch("k", cursor, field->Layout(), *batch);
      ASSERT_TRUE(::tests::InvertTokens(*field, row, *batch, true));
    }
    ScatterScratch scratch;
    ScatteredField remapped{mem, scratch};
    remapped.Reset(*field, order);
    EXPECT_LT(0, ReorderBytes(scratch));
    EXPECT_LE(ReorderBytes(scratch), ReorderScratchBytes(*field))
      << static_cast<int>(field->Layout());
  }
}

struct RejectFill {
  TokenBatch& batch;
  std::vector<DocRun>& runs;

  void operator()(
    doc_id_t doc, std::initializer_list<std::string_view> terms,
    std::initializer_list<uint32_t> pos = {},
    std::initializer_list<std::pair<uint32_t, uint32_t>> offs = {}) const {
    batch.count = 0;
    runs.clear();
    auto p = pos.begin();
    auto o = offs.begin();
    for (const auto t : terms) {
      const auto i = batch.count++;
      batch.terms[i] =
        duckdb::string_t{t.data(), static_cast<uint32_t>(t.size())};
      if (p != pos.end()) {
        batch.pos[i] = *p++;
      }
      if (o != offs.end()) {
        batch.offs_start[i] = o->first;
        batch.offs_end[i] = o->second;
        ++o;
      }
    }
    runs.push_back({doc, batch.count});
  }
};

TEST(InverterRejectTest, NonMonotonicPosLeavesLogUntouched) {
  const auto features = IndexFeatures::Freq | IndexFeatures::Pos;
  auto& mem = DefaultMemory();
  FieldsInverter inv_a{mem};
  FieldsInverter inv_b{mem};
  auto* a = inv_a.Emplace(1, StringLayout::kStrings, features);
  auto* b = inv_b.Emplace(1, StringLayout::kStrings, features);
  a->Configure({.explicit_pos = true});
  b->Configure({.explicit_pos = true});

  auto batch = std::make_unique<TokenBatch>();
  std::vector<DocRun> runs;
  const RejectFill fill{*batch, runs};
  const auto doc0 = doc_limits::kMin;

  fill(doc0, {"alpha", "bravo"}, {1, 2});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0, {"alpha", "bravo"}, {1, 2});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  const auto log_size = a->Log().Size();
  const auto doc_slots = a->Log().DocTokens().Size();
  fill(doc0 + 1, {"charlie", "delta"}, {5, 3});
  ASSERT_FALSE(a->InvertBlock(*batch, {{runs}}));
  ASSERT_EQ("the tokenizer produced invalid token positions", a->Error());
  ASSERT_EQ(log_size, a->Log().Size());
  ASSERT_EQ(doc_slots, a->Log().DocTokens().Size());

  fill(doc0 + 2, {"echo"}, {1});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0 + 2, {"echo"}, {1});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  AssertSameScatter(*a, *b, mem);
}

TEST(InverterRejectTest, PosPastTheLimitLeavesLogUntouched) {
  const auto features = IndexFeatures::Freq | IndexFeatures::Pos;
  auto& mem = DefaultMemory();
  FieldsInverter inv_a{mem};
  FieldsInverter inv_b{mem};
  auto* a = inv_a.Emplace(1, StringLayout::kStrings, features);
  auto* b = inv_b.Emplace(1, StringLayout::kStrings, features);
  a->Configure({.explicit_pos = true});
  b->Configure({.explicit_pos = true});

  auto batch = std::make_unique<TokenBatch>();
  std::vector<DocRun> runs;
  const RejectFill fill{*batch, runs};
  const auto doc0 = doc_limits::kMin;

  fill(doc0, {"alpha", "bravo"}, {1, pos_limits::max()});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0, {"alpha", "bravo"}, {1, pos_limits::max()});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  const auto log_size = a->Log().Size();
  const auto doc_slots = a->Log().DocTokens().Size();
  fill(doc0 + 1, {"charlie", "delta"}, {1, pos_limits::max() + 1});
  ASSERT_FALSE(a->InvertBlock(*batch, {{runs}}));
  ASSERT_EQ("the document has more than 2147483647 token positions",
            a->Error());
  ASSERT_EQ(log_size, a->Log().Size());
  ASSERT_EQ(doc_slots, a->Log().DocTokens().Size());

  fill(doc0 + 2, {"echo"}, {1});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0 + 2, {"echo"}, {1});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  AssertSameScatter(*a, *b, mem);
}

TEST(InverterRejectTest, ZeroPosLeavesLogUntouched) {
  const auto features = IndexFeatures::Freq | IndexFeatures::Pos;
  auto& mem = DefaultMemory();
  FieldsInverter inv_a{mem};
  FieldsInverter inv_b{mem};
  auto* a = inv_a.Emplace(1, StringLayout::kStrings, features);
  auto* b = inv_b.Emplace(1, StringLayout::kStrings, features);
  a->Configure({.explicit_pos = true});
  b->Configure({.explicit_pos = true});

  auto batch = std::make_unique<TokenBatch>();
  std::vector<DocRun> runs;
  const RejectFill fill{*batch, runs};
  const auto doc0 = doc_limits::kMin;

  fill(doc0, {"alpha", "bravo"}, {1, 2});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0, {"alpha", "bravo"}, {1, 2});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  const auto log_size = a->Log().Size();
  const auto doc_slots = a->Log().DocTokens().Size();
  fill(doc0 + 1, {"charlie", "delta"}, {0, 0});
  ASSERT_FALSE(a->InvertBlock(*batch, {{runs}}));
  ASSERT_EQ("the tokenizer produced invalid token positions", a->Error());
  ASSERT_EQ(log_size, a->Log().Size());
  ASSERT_EQ(doc_slots, a->Log().DocTokens().Size());

  fill(doc0 + 2, {"echo"}, {1});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0 + 2, {"echo"}, {1});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  AssertSameScatter(*a, *b, mem);
}

TEST(InverterRejectTest, OffsetRegressionLeavesLogUntouched) {
  const auto features =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  auto& mem = DefaultMemory();
  FieldsInverter inv_a{mem};
  FieldsInverter inv_b{mem};
  auto* a = inv_a.Emplace(1, StringLayout::kStrings, features);
  auto* b = inv_b.Emplace(1, StringLayout::kStrings, features);

  auto batch = std::make_unique<TokenBatch>();
  std::vector<DocRun> runs;
  const RejectFill fill{*batch, runs};
  const auto doc0 = doc_limits::kMin;

  fill(doc0, {"alpha", "bravo"}, {}, {{0, 5}, {6, 11}});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0, {"alpha", "bravo"}, {}, {{0, 5}, {6, 11}});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  const auto log_size = a->Log().Size();
  const auto doc_slots = a->Log().DocTokens().Size();
  fill(doc0 + 1, {"charlie"}, {}, {{5, 3}});
  ASSERT_FALSE(a->InvertBlock(*batch, {{runs}}));
  ASSERT_EQ("the tokenizer produced invalid token offsets", a->Error());
  ASSERT_EQ(log_size, a->Log().Size());
  ASSERT_EQ(doc_slots, a->Log().DocTokens().Size());

  fill(doc0 + 2, {"echo"}, {}, {{0, 4}});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0 + 2, {"echo"}, {}, {{0, 4}});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  AssertSameScatter(*a, *b, mem);
}

TEST(InverterRejectTest, OffsetWraparoundLeavesLogUntouched) {
  const auto features =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  auto& mem = DefaultMemory();
  FieldsInverter inv_a{mem};
  FieldsInverter inv_b{mem};
  auto* a = inv_a.Emplace(1, StringLayout::kStrings, features);
  auto* b = inv_b.Emplace(1, StringLayout::kStrings, features);

  auto batch = std::make_unique<TokenBatch>();
  std::vector<DocRun> runs;
  const RejectFill fill{*batch, runs};
  const auto doc0 = doc_limits::kMin;

  fill(doc0, {"alpha"}, {}, {{0, 4000000000u}});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0, {"alpha"}, {}, {{0, 4000000000u}});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  const auto log_size = a->Log().Size();
  const auto doc_slots = a->Log().DocTokens().Size();
  fill(doc0, {"bravo"}, {}, {{0, 400000000u}});
  ASSERT_FALSE(a->InvertBlock(*batch, {{runs}}));
  ASSERT_EQ("the tokenizer produced invalid token offsets", a->Error());
  ASSERT_EQ(log_size, a->Log().Size());
  ASSERT_EQ(doc_slots, a->Log().DocTokens().Size());

  fill(doc0 + 1, {"echo"}, {}, {{0, 4}});
  ASSERT_TRUE(a->InvertBlock(*batch, {{runs}}));
  fill(doc0 + 1, {"echo"}, {}, {{0, 4}});
  ASSERT_TRUE(b->InvertBlock(*batch, {{runs}}));

  AssertSameScatter(*a, *b, mem);
}

TEST(InverterPipelineTest, TermsLayoutKeywordPostings) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(3, StringLayout::kStrings, IndexFeatures::Freq);

  const auto d = doc_limits::kMin;
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("red")));
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("green")));
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("red")));
  ASSERT_TRUE(InvertKeyword(*field, d + 1, ToBytesView("green")));
  ASSERT_TRUE(InvertKeyword(*field, d + 2, ToBytesView("solo")));

  ASSERT_EQ(3, field->Dictionary().Size());
  ASSERT_EQ(5, field->Log().Size());

  AssertField(*field, mem, {"green", "red", "solo"},
              {
                {{d, 1, {}, {}}, {d + 1, 1, {}, {}}},
                {{d, 2, {}, {}}},
                {{d + 2, 1, {}, {}}},
              });
}

TEST(InverterPipelineTest, TermsLayoutRepeatedKeywords) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(5, StringLayout::kStrings, IndexFeatures::Freq);

  const auto d = doc_limits::kMin;
  for (uint32_t k = 0; k < 5; ++k) {
    ASSERT_TRUE(InvertKeyword(*field, d + k, ToBytesView("quint")));
    if (k < 3) {
      ASSERT_TRUE(InvertKeyword(*field, d + k, ToBytesView("trip")));
    }
    if (k == 1) {
      for (int r = 0; r < 4; ++r) {
        ASSERT_TRUE(InvertKeyword(*field, d + k, ToBytesView("rep")));
      }
    }
  }

  ASSERT_EQ(3, field->Dictionary().Size());
  ASSERT_EQ(12, field->Log().Size());

  AssertField(*field, mem, {"quint", "rep", "trip"},
              {
                {{d, 1, {}, {}},
                 {d + 1, 1, {}, {}},
                 {d + 2, 1, {}, {}},
                 {d + 3, 1, {}, {}},
                 {d + 4, 1, {}, {}}},
                {{d + 1, 4, {}, {}}},
                {{d, 1, {}, {}}, {d + 1, 1, {}, {}}, {d + 2, 1, {}, {}}},
              });
}

TEST(InverterPipelineTest, TermsLayoutDistinctKeywords) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(4, StringLayout::kStrings, IndexFeatures::Freq);

  const auto d = doc_limits::kMin;
  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("pk_b")));
  ASSERT_TRUE(InvertKeyword(*field, d + 1, ToBytesView("pk_a")));
  ASSERT_TRUE(InvertKeyword(*field, d + 2, ToBytesView("pk_c")));

  ASSERT_EQ(3, field->Dictionary().Size());
  ASSERT_EQ(3, field->Log().Size());

  AssertField(*field, mem, {"pk_a", "pk_b", "pk_c"},
              {
                {{d + 1, 1, {}, {}}},
                {{d, 1, {}, {}}},
                {{d + 2, 1, {}, {}}},
              });
}

TEST(InverterPipelineTest, MultiBatchLongValue) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings,
                            IndexFeatures::Freq | IndexFeatures::Pos);

  auto batch = std::make_unique<TokenBatch>();
  std::string text;
  constexpr size_t kTokens = 3000;
  for (size_t i = 0; i < kTokens; ++i) {
    text += "t" + std::to_string(i) + " ";
  }

  const auto d = doc_limits::kMin;
  bool more;
  size_t rounds = 0;
  size_t cursor = 0;
  do {
    batch->count = 0;
    more = FillSplitBatch(text, cursor, TokenLayout::TermsPos, *batch);
    ASSERT_TRUE(::tests::InvertTokens(*field, d, *batch, !more));
    ++rounds;
  } while (more);
  ASSERT_GT(rounds, 1);
  ASSERT_EQ(kTokens, field->Dictionary().Size());
  ASSERT_EQ(kTokens, field->Log().Size());

  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(*field);
  ASSERT_EQ(kTokens, scattered.TermCount());
  for (size_t r = 0; r < kTokens; ++r) {
    ASSERT_EQ(scattered.TermBegin(r) + 1, scattered.TermEnd(r));
  }
}

TEST(InverterPipelineTest, MultiBatchOffsets) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  const auto features =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  auto* field = inv.Emplace(1, StringLayout::kStrings, features);

  constexpr size_t kOccurrences = 1500;
  std::string text;
  for (size_t i = 0; i < kOccurrences; ++i) {
    text += "aaa ";
  }

  auto batch = std::make_unique<TokenBatch>();
  const auto d = doc_limits::kMin;
  bool more;
  size_t rounds = 0;
  size_t cursor = 0;
  do {
    batch->count = 0;
    more = FillSplitBatch(text, cursor, TokenLayout::TermsPosOffs, *batch);
    ASSERT_TRUE(::tests::InvertTokens(*field, d, *batch, !more));
    ++rounds;
  } while (more);
  ASSERT_GT(rounds, 1);

  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(*field);

  ASSERT_EQ(1, scattered.TermCount());
  EXPECT_EQ(ToBytesView("aaa"), TermBytes(scattered, 0));
  const auto got = ReadTermPostings(scattered, 0, features);
  ASSERT_EQ(1, got.size());
  ASSERT_EQ(d, got[0].doc);
  ASSERT_EQ(kOccurrences, got[0].offsets.size());
  for (uint32_t k = 0; k < kOccurrences; ++k) {
    EXPECT_EQ(4 * k, got[0].offsets[k].first);
    EXPECT_EQ(4 * k + 3, got[0].offsets[k].second);
  }
}

TEST(InverterPipelineTest, DenseAfterExplicitDoc) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  const auto features = IndexFeatures::Freq | IndexFeatures::Pos;
  auto* field = inv.Emplace(1, StringLayout::kStrings, features);
  field->Configure({.explicit_pos = true});

  const auto d = doc_limits::kMin;

  auto batch = std::make_unique<TokenBatch>();
  batch->count = 2;
  batch->terms[0] = duckdb::string_t{"a", 1};
  batch->pos[0] = 1;
  batch->terms[1] = duckdb::string_t{"b", 1};
  batch->pos[1] = 2;
  ASSERT_TRUE(::tests::InvertTokens(*field, d, *batch, true));

  ASSERT_TRUE(InvertKeyword(*field, d, ToBytesView("c")));

  AssertField(*field, mem, {"a", "b", "c"},
              {
                {{d, 1, {1}, {}}},
                {{d, 1, {2}, {}}},
                {{d, 1, {3}, {}}},
              });
}

}  // namespace
namespace {

TEST(InverterEndToEndTest, InsertKeywordAndTokensThroughWriter) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session();
  constexpr field_id kKeyword = 1;
  constexpr field_id kText = 2;
  constexpr auto kKeywordFeatures = IndexFeatures::Freq;
  constexpr auto kTextFeatures =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;

  auto batch = std::make_unique<TokenBatch>();
  const std::vector<std::pair<std::string, std::string>> rows = {
    {"alpha", "quick brown fox"},
    {"beta", "the quick fox"},
    {"alpha", "fox fox brown"},
  };

  {
    auto& trx = writer;
    for (const auto& [keyword, text] : rows) {
      auto doc = trx.Insert();
      const auto d = doc.DocId();
      const duckdb::string_t kw{keyword.data(),
                                static_cast<uint32_t>(keyword.size())};
      ASSERT_TRUE(doc.WithField(kKeyword, StringLayout::kStrings,
                                kKeywordFeatures, [&](FieldInverter& fld) {
                                  return fld.InvertKeywords(
                                    [&](auto&& emit) { emit(kw, d); });
                                }));
      bool more;
      size_t cursor = 0;
      std::vector<DocRun> runs;
      ASSERT_TRUE(doc.WithField(
        kText, StringLayout::kStrings, kTextFeatures, [&](FieldInverter& fld) {
          do {
            batch->count = 0;
            runs.clear();
            more =
              FillSplitBatch(text, cursor, TokenLayout::TermsPosOffs, *batch);
            runs.push_back({d, batch->count});
            if (!fld.InvertBlock(*batch, DocRuns{{runs}, more})) {
              return false;
            }
          } while (more);
          return true;
        }));
    }
  }
  dir.Commit(writer);

  auto reader = dir.Read();
  ASSERT_EQ(3, reader.Docs());
  const auto& segment = (reader)[0];

  const auto* keyword_reader = segment.Field(kKeyword);
  ASSERT_NE(nullptr, keyword_reader);
  {
    auto terms = keyword_reader->iterator();
    ASSERT_TRUE(terms->next());
    EXPECT_EQ(ToBytesView("alpha"), terms->value());
    auto docs = ::tests::Docs(*keyword_reader, terms->cookie(),
                              kKeywordFeatures, terms->positions());
    ASSERT_FALSE(irs::doc_limits::eof(docs->Next()));
    ASSERT_FALSE(irs::doc_limits::eof(docs->Next()));
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
    ASSERT_TRUE(terms->next());
    EXPECT_EQ(ToBytesView("beta"), terms->value());
    ASSERT_FALSE(terms->next());
  }

  const auto* text_reader = segment.Field(kText);
  ASSERT_NE(nullptr, text_reader);
  ASSERT_EQ(kTextFeatures,
            text_reader->meta().index_features &
              (IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs));
  {
    auto terms = text_reader->iterator();
    ASSERT_TRUE(terms->seek(ToBytesView("fox")));
    auto docs = ::tests::Docs(*text_reader, terms->cookie(), kTextFeatures,
                              terms->positions());
    auto* pos = docs->Positions();
    ASSERT_NE(nullptr, pos);

    ASSERT_FALSE(irs::doc_limits::eof(docs->Next()));
    EXPECT_EQ(1, docs->GetFreq());
    ASSERT_TRUE(pos->next());
    EXPECT_EQ(3, pos->value());

    ASSERT_FALSE(irs::doc_limits::eof(docs->Next()));
    ASSERT_FALSE(irs::doc_limits::eof(docs->Next()));
    EXPECT_EQ(2, docs->GetFreq());
    ASSERT_TRUE(pos->next());
    EXPECT_EQ(1, pos->value());
    auto* offs = irs::GetMutable<OffsAttr>(pos);
    ASSERT_NE(nullptr, offs);
    EXPECT_EQ(0, offs->start);
    EXPECT_EQ(3, offs->end);
    ASSERT_TRUE(pos->next());
    EXPECT_EQ(2, pos->value());
    ASSERT_FALSE(pos->next());
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
  }
}

TEST(InverterEndToEndTest, TermCrossingScatterBlockBoundary) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session();
  constexpr field_id kFreq3 = 1;
  constexpr field_id kFreq1 = 2;
  constexpr auto kFeatures =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  constexpr doc_id_t kFreq3Docs = 30000;
  constexpr doc_id_t kFreq1Docs = 70000;

  const duckdb::string_t term{"t", 1};
  auto batch = std::make_unique<TokenBatch>();

  {
    auto& trx = writer;
    for (doc_id_t i = 0; i < kFreq1Docs; ++i) {
      auto doc = trx.Insert();
      const auto d = doc.DocId();
      if (i < kFreq3Docs) {
        ASSERT_TRUE(doc.WithField(
          kFreq3, StringLayout::kStrings, kFeatures, [&](FieldInverter& fld) {
            batch->count = 3;
            for (uint32_t k = 0; k < 3; ++k) {
              batch->terms[k] = term;
              batch->pos[k] = 1 + k;
              batch->offs_start[k] = 2 * k;
              batch->offs_end[k] = 2 * k + 1;
            }
            const DocRun run{d, 3};
            return fld.InvertBlock(*batch, DocRuns{{&run, 1}, false});
          }));
      }
      ASSERT_TRUE(doc.WithField(
        kFreq1, StringLayout::kStrings, kFeatures, [&](FieldInverter& fld) {
          batch->count = 1;
          batch->terms[0] = term;
          batch->pos[0] = 1;
          batch->offs_start[0] = 0;
          batch->offs_end[0] = 1;
          const DocRun run{d, 1};
          return fld.InvertBlock(*batch, DocRuns{{&run, 1}, false});
        }));
    }
  }
  dir.Commit(writer);

  auto reader = dir.Read();
  ASSERT_EQ(kFreq1Docs, reader.Docs());
  const auto& segment = (reader)[0];

  {
    const auto* field = segment.Field(kFreq3);
    ASSERT_NE(nullptr, field);
    auto terms = field->iterator();
    ASSERT_TRUE(terms->next());
    EXPECT_EQ(ToBytesView("t"), terms->value());
    auto docs =
      ::tests::Docs(*field, terms->cookie(), kFeatures, terms->positions());
    auto* pos = docs->Positions();
    ASSERT_NE(nullptr, pos);
    auto* offs = irs::GetMutable<OffsAttr>(pos);
    ASSERT_NE(nullptr, offs);
    doc_id_t expected = doc_limits::kMin;
    for (doc_id_t i = 0; i < kFreq3Docs; ++i, ++expected) {
      ASSERT_EQ(expected, docs->Next());
      ASSERT_EQ(3, docs->GetFreq());
      for (uint32_t k = 0; k < 3; ++k) {
        ASSERT_TRUE(pos->next());
        ASSERT_EQ(1 + k, pos->value());
        ASSERT_EQ(2 * k, offs->start);
        ASSERT_EQ(2 * k + 1, offs->end);
      }
      ASSERT_FALSE(pos->next());
    }
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
    ASSERT_FALSE(terms->next());
  }
  {
    const auto* field = segment.Field(kFreq1);
    ASSERT_NE(nullptr, field);
    auto terms = field->iterator();
    ASSERT_TRUE(terms->next());
    auto docs =
      ::tests::Docs(*field, terms->cookie(), kFeatures, terms->positions());
    doc_id_t expected = doc_limits::kMin;
    for (doc_id_t i = 0; i < kFreq1Docs; ++i, ++expected) {
      ASSERT_EQ(expected, docs->Next());
      ASSERT_EQ(1, docs->GetFreq());
    }
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
    ASSERT_FALSE(terms->next());
  }
}

bool InsertNullIfAny(const SegmentWriter::Batch& doc, field_id id,
                     const duckdb::UnifiedVectorFormat& fmt, uint32_t n,
                     doc_id_t first_doc) {
  return !analysis::HasInvalidRows(fmt, n) ||
         doc.WithMemberDocs(id, DictLayout::String, [&](MemberDocs& docs) {
           docs.PushNulls(fmt, n, first_doc);
         });
}

TEST(InverterEndToEndTest, NullBlockUvfAllValidMaskCreatesNoField) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session();
  constexpr field_id kKeyword = 1;
  constexpr field_id kNull = 2;

  {
    auto& trx = writer;
    auto doc = trx.Insert(3);
    ASSERT_TRUE(doc);
    const auto d = doc.DocId();

    duckdb::Vector vec{duckdb::LogicalType::VARCHAR};
    auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
    slots[0] = duckdb::string_t{"a", 1};
    slots[1] = duckdb::string_t{"b", 1};
    slots[2] = duckdb::string_t{"c", 1};
    auto& validity = duckdb::FlatVector::ValidityMutable(vec);
    validity.SetInvalid(0);
    validity.SetValid(0);
    duckdb::UnifiedVectorFormat fmt;
    vec.ToUnifiedFormat(fmt);
    ASSERT_FALSE(fmt.validity.CannotHaveNull());

    ASSERT_TRUE(doc.WithField(
      kKeyword, StringLayout::kStrings, IndexFeatures::None,
      [&](FieldInverter& fld) { return fld.InvertKeywordBlock(fmt, 3, d); }));
    ASSERT_TRUE(InsertNullIfAny(doc, kNull, fmt, 3, d));
  }
  dir.Commit(writer);

  auto reader = dir.Read();
  const auto& segment = (reader)[0];
  ASSERT_NE(nullptr, segment.Field(kKeyword));
  ASSERT_EQ(nullptr, segment.Field(kNull, StringLayout::kNulls));
}

TEST(InverterEndToEndTest, NullBlockUvfInvalidRows) {
  ::tests::IndexDir dir{TestEnv::MemoryRoot()};
  auto writer = dir.Session();
  constexpr field_id kKeyword = 1;
  constexpr field_id kNull = 2;
  irs::doc_id_t d = irs::doc_limits::kInvalid;

  {
    auto& trx = writer;
    {
      auto doc = trx.Insert(3);
      ASSERT_TRUE(doc);
      d = doc.DocId();

      duckdb::Vector vec{duckdb::LogicalType::VARCHAR};
      auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
      slots[0] = duckdb::string_t{"a", 1};
      slots[2] = duckdb::string_t{"c", 1};
      duckdb::FlatVector::ValidityMutable(vec).SetInvalid(1);
      duckdb::UnifiedVectorFormat fmt;
      vec.ToUnifiedFormat(fmt);

      ASSERT_TRUE(doc.WithField(
        kKeyword, StringLayout::kStrings, IndexFeatures::None,
        [&](FieldInverter& fld) { return fld.InvertKeywordBlock(fmt, 3, d); }));
      ASSERT_TRUE(InsertNullIfAny(doc, kNull, fmt, 3, d));
    }
    {
      auto doc = trx.Insert(3);
      ASSERT_TRUE(doc);
      const auto d2 = doc.DocId();
      ASSERT_EQ(d + 3, d2);

      duckdb::Vector vec{duckdb::LogicalType::VARCHAR};
      auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
      slots[0] = duckdb::string_t{"c", 1};
      slots[2] = duckdb::string_t{"a", 1};
      duckdb::FlatVector::ValidityMutable(vec).SetInvalid(1);
      duckdb::SelectionVector sel{3};
      sel.set_index(0, 2);
      sel.set_index(1, 1);
      sel.set_index(2, 0);
      vec.Slice(sel, 3);
      duckdb::UnifiedVectorFormat fmt;
      vec.ToUnifiedFormat(fmt);
      ASSERT_NE(duckdb::FlatVector::IncrementalSelectionVector(), fmt.sel);

      ASSERT_TRUE(doc.WithField(kKeyword, StringLayout::kStrings,
                                IndexFeatures::None, [&](FieldInverter& fld) {
                                  return fld.InvertKeywordBlock(fmt, 3, d2);
                                }));
      ASSERT_TRUE(InsertNullIfAny(doc, kNull, fmt, 3, d2));
    }
  }
  dir.Commit(writer);

  auto reader = dir.Read();
  const auto& segment = (reader)[0];

  const auto* keyword_reader = segment.Field(kKeyword);
  ASSERT_NE(nullptr, keyword_reader);
  {
    auto terms = keyword_reader->iterator();
    ASSERT_TRUE(terms->next());
    EXPECT_EQ(ToBytesView("a"), terms->value());
    auto docs =
      ::tests::Docs(*keyword_reader, terms->cookie(), IndexFeatures::None);
    EXPECT_EQ(d, docs->Next());
    EXPECT_EQ(d + 3, docs->Next());
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
    ASSERT_TRUE(terms->next());
    EXPECT_EQ(ToBytesView("c"), terms->value());
    docs = ::tests::Docs(*keyword_reader, terms->cookie(), IndexFeatures::None);
    EXPECT_EQ(d + 2, docs->Next());
    EXPECT_EQ(d + 5, docs->Next());
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
    ASSERT_FALSE(terms->next());
  }

  const auto* null_reader = segment.Field(kNull, StringLayout::kNulls);
  ASSERT_NE(nullptr, null_reader);
  {
    auto terms = null_reader->iterator();
    ASSERT_TRUE(terms->next());
    EXPECT_EQ(irs::bytes_view{}, terms->value());
    auto docs =
      ::tests::Docs(*null_reader, terms->cookie(), IndexFeatures::None);
    EXPECT_EQ(d + 1, docs->Next());
    EXPECT_EQ(d + 4, docs->Next());
    ASSERT_TRUE(irs::doc_limits::eof(docs->Next()));
    ASSERT_FALSE(terms->next());
  }
}

}  // namespace
namespace {

class WhitespaceSyn final
  : public ::tests::MockTokenizer<
      WhitespaceSyn, irs::TokenTraits{.explicit_pos = true, .offsets = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "test_whitespace_syn";
  }

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t raw, TokenSink& sink) {
    const std::string_view value{raw.GetData(), raw.GetSize()};
    uint32_t pos = 0;
    size_t cursor = 0;
    const auto emit = [&](std::string_view tok, uint32_t inc, uint32_t start,
                          uint32_t end) {
      pos += inc;
      ::tests::EmitCopy<Layout>(sink, ToBytesView(tok), pos, Offs{start, end});
    };
    for (;;) {
      while (cursor < value.size() && value[cursor] == ' ') {
        ++cursor;
      }
      if (cursor >= value.size()) {
        return true;
      }
      const size_t start = cursor;
      while (cursor < value.size() && value[cursor] != ' ') {
        ++cursor;
      }
      const std::string_view tok{value.data() + start, cursor - start};
      emit(tok, 1, static_cast<uint32_t>(start), static_cast<uint32_t>(cursor));
      if (tok == "syn") {
        emit("SYN", 0, static_cast<uint32_t>(start),
             static_cast<uint32_t>(cursor));
      }
    }
  }
};

struct DumpedPosting {
  doc_id_t doc;
  uint32_t freq;
  std::vector<uint32_t> positions;
  std::vector<std::pair<uint32_t, uint32_t>> offsets;
  bool operator==(const DumpedPosting&) const = default;
};
struct DumpedTerm {
  std::string term;
  std::vector<DumpedPosting> postings;
  bool operator==(const DumpedTerm&) const = default;
};

std::vector<DumpedTerm> DumpField(const FieldInverter& field,
                                  duckdb::Allocator& mem) {
  ScatterScratch scratch;
  ScatteredField scattered{mem, scratch};
  scattered.Reset(field);

  std::vector<DumpedTerm> out;
  for (size_t rank = 0; rank < scattered.TermCount(); ++rank) {
    const auto tv = TermBytes(scattered, rank);
    DumpedTerm dt;
    dt.term.assign(reinterpret_cast<const char*>(tv.data()), tv.size());
    for (auto& p :
         ReadTermPostings(scattered, rank, field.Meta().index_features)) {
      dt.postings.push_back(
        {p.doc, p.freq, std::move(p.positions), std::move(p.offsets)});
    }
    out.push_back(std::move(dt));
  }
  return out;
}

TEST(InverterDriverTest, SynonymOverlapsExactPostings) {
  const auto features =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;

  const std::vector<std::vector<std::string>> docs = {
    {"the quick syn fox"},
    {"syn syn brown", "second value here"},
    {"lazy dog"},
  };

  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings, features);

  WhitespaceSyn analyzer;
  field->Configure(analyzer.Traits());
  const auto invert = [&](TokenBatch& batch, DocRuns runs) {
    ASSERT_TRUE(field->InvertBlock(batch, runs));
  };
  ::tests::FnTokenSink sink{TokenLayout::TermsPosOffs, invert};
  doc_id_t d = doc_limits::kMin;
  for (const auto& values : docs) {
    for (const auto& v : values) {
      sink.writer.BeginValue(d, static_cast<uint32_t>(v.size()));
      ASSERT_TRUE(analyzer.Fill(v, sink.writer, {sink.layout}));
      sink.writer.EndValue();
      sink.writer.Finish();
    }
    ++d;
  }

  const auto d0 = doc_limits::kMin;
  AssertField(
    *field, mem,
    {"SYN", "brown", "dog", "fox", "here", "lazy", "quick", "second", "syn",
     "the", "value"},
    {
      {{d0, 1, {3}, {{10, 13}}}, {d0 + 1, 2, {1, 2}, {{0, 3}, {4, 7}}}},
      {{d0 + 1, 1, {3}, {{8, 13}}}},
      {{d0 + 2, 1, {2}, {{5, 8}}}},
      {{d0, 1, {4}, {{14, 17}}}},
      {{d0 + 1, 1, {6}, {{26, 30}}}},
      {{d0 + 2, 1, {1}, {{0, 4}}}},
      {{d0, 1, {2}, {{4, 9}}}},
      {{d0 + 1, 1, {4}, {{13, 19}}}},
      {{d0, 1, {3}, {{10, 13}}}, {d0 + 1, 2, {1, 2}, {{0, 3}, {4, 7}}}},
      {{d0, 1, {1}, {{0, 3}}}},
      {{d0 + 1, 1, {5}, {{20, 25}}}},
    });
}

TEST(InverterColumnFillTest, MatchesPerValue) {
  const auto features =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  const auto layout = TokenLayout::TermsPosOffs;

  auto make_config = [] {
    analysis::TokenizerOptions cfg;
    cfg.config = analysis::DelimitedTokenizer::Options{.delimiter = ","};
    return cfg;
  };

  std::vector<std::string> docs = {"a,bb,ccc", "bb,a", "ddd,a,bb"};
  std::string long_value;
  for (size_t i = 0; i < 1500; ++i) {
    long_value += "t" + std::to_string(i % 97) + ",";
  }
  long_value.pop_back();
  docs.push_back(std::move(long_value));

  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* by_value = inv.Emplace(1, StringLayout::kStrings, features);
  auto* by_column = inv.Emplace(2, StringLayout::kStrings, features);

  {
    auto analyzer = ::tests::MakeBound(make_config());
    ASSERT_NE(nullptr, analyzer);
    const auto invert = [&](TokenBatch& batch, DocRuns runs) {
      ASSERT_TRUE(by_value->InvertBlock(batch, runs));
    };
    ::tests::FnTokenSink sink{layout, invert};
    doc_id_t d = doc_limits::kMin;
    for (const auto& v : docs) {
      sink.writer.BeginValue(d, static_cast<uint32_t>(v.size()));
      ASSERT_TRUE(analyzer->Fill(v, sink.writer, {sink.layout}));
      sink.writer.EndValue();
      sink.writer.Finish();
      ++d;
    }
  }

  {
    auto analyzer = ::tests::MakeBound(make_config());
    ASSERT_NE(nullptr, analyzer);
    std::vector<duckdb::string_t> values;
    for (const auto& v : docs) {
      values.push_back(
        duckdb::string_t{v.data(), static_cast<uint32_t>(v.size())});
    }
    const auto invert = [&](TokenBatch& batch, DocRuns runs) {
      ASSERT_TRUE(by_column->InvertBlock(batch, runs));
    };
    ::tests::FnTokenSink sink{layout, invert};
    ::tests::FillColumn(*analyzer, values, doc_limits::kMin, sink.writer,
                        sink.layout);
    sink.writer.Finish();
  }

  ASSERT_EQ(by_value->Dictionary().Size(), by_column->Dictionary().Size());
  ASSERT_EQ(by_value->Log().Size(), by_column->Log().Size());
  AssertSameScatter(*by_value, *by_column, mem);
}

TEST(InverterBlockTextTest, MatchesPerValueTokens) {
  const auto features = IndexFeatures::Freq | IndexFeatures::Pos;
  const auto layout = TokenLayout::TermsPos;

  auto make_config = [] {
    analysis::TokenizerOptions cfg;
    cfg.config = analysis::DelimitedTokenizer::Options{.delimiter = ","};
    return cfg;
  };

  std::vector<std::string> docs = {"a,bb,ccc", "", "bb,a"};
  std::string long_value;
  for (size_t i = 0; i < 1500; ++i) {
    long_value += "t" + std::to_string(i % 97) + ",";
  }
  long_value.pop_back();
  docs.push_back(std::move(long_value));
  docs.push_back("tail,a");

  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* per_value = inv.Emplace(1, StringLayout::kStrings, features);
  auto* block = inv.Emplace(2, StringLayout::kStrings, features);

  {
    auto analyzer = ::tests::MakeBound(make_config());
    const auto invert = [&](TokenBatch& batch, DocRuns runs) {
      ASSERT_TRUE(per_value->InvertBlock(batch, runs));
    };
    ::tests::FnTokenSink sink{layout, invert};
    doc_id_t d = doc_limits::kMin;
    for (const auto& v : docs) {
      sink.writer.BeginValue(d, static_cast<uint32_t>(v.size()));
      ASSERT_TRUE(analyzer->Fill(v, sink.writer, {sink.layout}));
      sink.writer.EndValue();
      sink.writer.Finish();
      ++d;
    }
  }

  {
    auto analyzer = ::tests::MakeBound(make_config());
    const auto invert = [&](TokenBatch& batch, DocRuns runs) {
      ASSERT_TRUE(block->InvertBlock(batch, runs));
    };
    ::tests::FnTokenSink sink{layout, invert};
    doc_id_t d = doc_limits::kMin;
    for (const auto& v : docs) {
      sink.writer.BeginValue(d, static_cast<uint32_t>(v.size()));
      ASSERT_TRUE(analyzer->Fill(v, sink.writer, {sink.layout}));
      sink.writer.EndValue();
      ++d;
    }
    sink.writer.Finish();
  }

  EXPECT_EQ(DumpField(*per_value, mem), DumpField(*block, mem));
}

struct DictionaryCase {
  std::vector<std::optional<std::string>> entries;
  std::vector<std::vector<uint32_t>> chunks;
};

DictionaryCase MakeDictionaryCase() {
  std::string long_value;
  for (size_t i = 0; i < 1500; ++i) {
    long_value += "t" + std::to_string(i % 97) + " ";
  }
  long_value.pop_back();
  return {
    .entries = {"quick brown fox", "syn syn brown", "", std::nullopt,
                std::move(long_value), "fox", "lazy syn dog",
                "orphan words only"},
    .chunks = {{0, 1, 3, 5, 0, 4, 2, 6, 6, 1}, {5, 4, 0, 3, 3, 6}},
  };
}

duckdb::Vector MakeEntries(const DictionaryCase& c) {
  duckdb::Vector values{duckdb::LogicalType::VARCHAR, c.entries.size()};
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(values);
  for (size_t e = 0; e < c.entries.size(); ++e) {
    if (!c.entries[e]) {
      duckdb::FlatVector::ValidityMutable(values).SetInvalid(e);
      continue;
    }
    slots[e] = duckdb::string_t{c.entries[e]->data(),
                                static_cast<uint32_t>(c.entries[e]->size())};
  }
  return values;
}

void FillFlatRows(analysis::Tokenizer& analyzer, FieldInverter& field,
                  const DictionaryCase& c, const std::vector<uint32_t>& rows,
                  doc_id_t first_doc) {
  field.Configure(analyzer.Traits());
  std::vector<duckdb::string_t> values(rows.size());
  duckdb::UnifiedVectorFormat fmt;
  fmt.sel = duckdb::FlatVector::IncrementalSelectionVector();
  fmt.physical_type = duckdb::PhysicalType::VARCHAR;
  fmt.validity = duckdb::ValidityMask{rows.size()};
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto& entry = c.entries[rows[i]];
    if (!entry) {
      fmt.validity.SetInvalid(i);
      continue;
    }
    values[i] =
      duckdb::string_t{entry->data(), static_cast<uint32_t>(entry->size())};
  }
  fmt.data = reinterpret_cast<duckdb::const_data_ptr_t>(values.data());
  const auto layout = field.Layout();
  const auto invert = [&](TokenBatch& batch, DocRuns runs) {
    ASSERT_TRUE(field.InvertBlock(batch, runs));
  };
  ::tests::FnTokenSink sink{layout, invert};
  analyzer.Fill(fmt, static_cast<uint32_t>(rows.size()), first_doc, sink.writer,
                {layout});
  sink.writer.Finish();
}

void FillDictionaryEntries(analysis::Tokenizer& analyzer, FieldInverter& field,
                           std::string_view id,
                           const duckdb::UnifiedVectorFormat& values,
                           uint32_t size) {
  field.Configure(analyzer.Traits());
  field.BeginDictionary(id, size);
  const auto layout = field.Layout();
  const auto append = [&](TokenBatch& batch, DocRuns runs) {
    ASSERT_TRUE(field.AppendEntries(batch, runs));
  };
  ::tests::FnTokenSink sink{layout, append};
  analyzer.Fill(values, size, doc_limits::kMin, sink.writer, {layout});
  sink.writer.Finish();
}

duckdb::UnifiedVectorFormat RowsFormat(duckdb::Vector& entries,
                                       const std::vector<uint32_t>& rows,
                                       duckdb::SelectionVector& sel,
                                       duckdb::Vector& sliced) {
  sel.Initialize(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    sel.set_index(i, rows[i]);
  }
  sliced.Slice(entries, sel, rows.size());
  duckdb::UnifiedVectorFormat fmt;
  sliced.ToUnifiedFormat(fmt);
  return fmt;
}

template<typename MakeAnalyzer>
void AssertDictionaryMatchesFlat(MakeAnalyzer make, IndexFeatures features) {
  const auto c = MakeDictionaryCase();
  auto entries = MakeEntries(c);
  const auto size = static_cast<uint32_t>(c.entries.size());

  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* flat = inv.Emplace(1, StringLayout::kStrings, features);
  auto* dict = inv.Emplace(2, StringLayout::kStrings, features);
  auto flat_analyzer = make();
  auto dict_analyzer = make();

  doc_id_t first_doc = doc_limits::kMin;
  for (const auto& rows : c.chunks) {
    FillFlatRows(*flat_analyzer, *flat, c, rows, first_doc);

    if (!dict->HasDictionary("entries", size)) {
      duckdb::UnifiedVectorFormat values;
      entries.ToUnifiedFormat(values);
      FillDictionaryEntries(*dict_analyzer, *dict, "entries", values, size);
    }
    duckdb::SelectionVector sel;
    duckdb::Vector sliced{duckdb::LogicalType::VARCHAR};
    const auto fmt = RowsFormat(entries, rows, sel, sliced);
    ASSERT_TRUE(dict->InvertDictionaryRows(
      fmt, static_cast<uint32_t>(rows.size()), first_doc));
    first_doc += static_cast<doc_id_t>(rows.size());
  }

  EXPECT_EQ(size, dict->Log().Entries().size());
  ASSERT_EQ(flat->Log().Size(), dict->Log().Size());
  AssertSameScatter(*flat, *dict, mem);
  EXPECT_EQ(DumpField(*flat, mem), DumpField(*dict, mem));
}

analysis::Tokenizer::ptr MakeSpaceDelimited() {
  analysis::TokenizerOptions cfg;
  cfg.config = analysis::DelimitedTokenizer::Options{.delimiter = " "};
  return ::tests::MakeBound(cfg);
}

TEST(InverterDictionaryTest, DensePositionsMatchFlat) {
  for (const auto features :
       {IndexFeatures::Freq, IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    AssertDictionaryMatchesFlat(MakeSpaceDelimited, features);
  }
}

TEST(InverterDictionaryTest, ExplicitPositionsMatchFlat) {
  for (const auto features :
       {IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    AssertDictionaryMatchesFlat(
      [] { return std::make_unique<WhitespaceSyn>(); }, features);
  }
}

TEST(InverterDictionaryTest, KeywordMatchesFlat) {
  const auto c = MakeDictionaryCase();
  auto entries = MakeEntries(c);
  const auto size = static_cast<uint32_t>(c.entries.size());

  for (const auto features :
       {IndexFeatures::Freq, IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    auto& mem = DefaultMemory();
    FieldsInverter inv{mem};
    auto* flat = inv.Emplace(1, StringLayout::kStrings, features);
    auto* dict = inv.Emplace(2, StringLayout::kStrings, features);

    doc_id_t first_doc = doc_limits::kMin;
    for (const auto& rows : c.chunks) {
      duckdb::SelectionVector sel;
      duckdb::Vector sliced{duckdb::LogicalType::VARCHAR};
      const auto fmt = RowsFormat(entries, rows, sel, sliced);
      const auto n = static_cast<uint32_t>(rows.size());
      ASSERT_TRUE(flat->InvertKeywordBlock(fmt, n, first_doc));
      if (!dict->HasDictionary("entries", size)) {
        duckdb::UnifiedVectorFormat values;
        entries.ToUnifiedFormat(values);
        ASSERT_TRUE(dict->InvertKeywordDictionary("entries", values, size));
      }
      ASSERT_TRUE(dict->InvertDictionaryRows(fmt, n, first_doc));
      first_doc += n;
    }

    ASSERT_EQ(flat->Log().Size(), dict->Log().Size());
    AssertSameScatter(*flat, *dict, mem);
    EXPECT_EQ(DumpField(*flat, mem), DumpField(*dict, mem));
  }
}

TEST(InverterDictionaryTest, ConstantMatchesFlat) {
  const std::string text = "quick brown fox syn";
  constexpr uint32_t kRows = 5;
  for (const auto features :
       {IndexFeatures::Freq, IndexFeatures::Freq | IndexFeatures::Pos,
        IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs}) {
    auto& mem = DefaultMemory();
    FieldsInverter inv{mem};
    auto* flat = inv.Emplace(1, StringLayout::kStrings, features);
    auto* dict = inv.Emplace(2, StringLayout::kStrings, features);
    auto flat_analyzer = MakeSpaceDelimited();
    auto dict_analyzer = MakeSpaceDelimited();

    const DictionaryCase c{.entries = {text}, .chunks = {}};
    FillFlatRows(*flat_analyzer, *flat, c, std::vector<uint32_t>(kRows, 0),
                 doc_limits::kMin);

    duckdb::Vector constant{duckdb::Value{text}, duckdb::count_t(kRows)};
    duckdb::UnifiedVectorFormat fmt;
    constant.ToUnifiedFormat(fmt);
    ASSERT_FALSE(dict->HasDictionary({}, 1));
    FillDictionaryEntries(*dict_analyzer, *dict, {}, fmt, 1);
    ASSERT_FALSE(dict->HasDictionary({}, 1));
    ASSERT_TRUE(dict->InvertDictionaryRows(fmt, kRows, doc_limits::kMin));

    ASSERT_EQ(flat->Log().Size(), dict->Log().Size());
    AssertSameScatter(*flat, *dict, mem);
  }
}

template<typename T>
void NumericBlockMatchesPerValue(const std::vector<T>& vals) {
  const auto features = IndexFeatures::None;

  auto& mem = DefaultMemory();
  FieldsInverter inv_ref{mem};
  FieldsInverter inv_blk{mem};
  auto* ref = inv_ref.Emplace(1, StringLayout::kStrings, features);
  auto* blk = inv_blk.Emplace(1, StringLayout::kStrings, features);

  {
    auto batch = std::make_unique<TokenBatch>();
    doc_id_t d = doc_limits::kMin;
    for (const auto v : vals) {
      batch->count = 0;
      AppendNumericTermsBlock(*batch, std::span<const T>{&v, 1});
      ASSERT_TRUE(::tests::InvertTokens(*ref, d, *batch, true));
      ++d;
    }
  }

  {
    auto batch = std::make_unique<TokenBatch>();
    std::vector<DocRun> runs;
    auto flush = [&] {
      if (batch->count != 0 || !runs.empty()) {
        ASSERT_TRUE(blk->InvertBlock(*batch, {{runs}}));
        batch->count = 0;
        runs.clear();
      }
    };
    doc_id_t d = doc_limits::kMin;
    for (const auto v : vals) {
      if (batch->count + 1 >= TokenBatch::kCapacity) {
        flush();
      }
      AppendNumericTermsBlock(*batch, std::span<const T>{&v, 1});
      runs.push_back({d, 1});
      ++d;
    }
    flush();
  }

  ASSERT_EQ(ref->Dictionary().Size(), blk->Dictionary().Size());
  ASSERT_EQ(ref->Log().Size(), blk->Log().Size());
  AssertSameScatter(*ref, *blk, mem);
}

TEST(InverterNumericBlockTest, MatchesPerValueStream) {
  {
    std::vector<int32_t> vals = {0,
                                 1,
                                 -1,
                                 42,
                                 65536,
                                 -65536,
                                 std::numeric_limits<int32_t>::min(),
                                 std::numeric_limits<int32_t>::max()};
    for (int32_t i = 0; i < 3000; ++i) {
      vals.push_back((i % 700) * 1000003);
    }
    NumericBlockMatchesPerValue(vals);
  }
  {
    std::vector<int64_t> vals = {0, -1, std::numeric_limits<int64_t>::min(),
                                 std::numeric_limits<int64_t>::max()};
    for (int64_t i = 0; i < 3000; ++i) {
      vals.push_back((i % 700) * 68719476737LL);
    }
    NumericBlockMatchesPerValue(vals);
  }
  {
    std::vector<double> vals = {0.0,
                                -0.0,
                                1.5,
                                -273.15,
                                std::numeric_limits<double>::infinity(),
                                -std::numeric_limits<double>::infinity()};
    for (int i = 0; i < 3000; ++i) {
      vals.push_back(static_cast<double>(i % 700) * 0.1);
    }
    NumericBlockMatchesPerValue(vals);
  }
}

TEST(InverterNumericBlockTest, BooleanMatchesPerValueStream) {
  const auto features = IndexFeatures::None;

  std::vector<bool> vals;
  for (int i = 0; i < 3000; ++i) {
    vals.push_back((i % 7) < 3);
  }

  auto& mem = DefaultMemory();
  FieldsInverter inv_ref{mem};
  FieldsInverter inv_blk{mem};
  auto* ref = inv_ref.Emplace(1, StringLayout::kStrings, features);
  auto* blk = inv_blk.Emplace(1, StringLayout::kStrings, features);

  {
    auto batch = std::make_unique<TokenBatch>();
    doc_id_t d = doc_limits::kMin;
    for (const bool v : vals) {
      batch->count = 0;
      const auto term = ::tests::BooleanTerm(v);
      batch->terms[batch->count++] =
        duckdb::string_t{term.data(), static_cast<uint32_t>(term.size())};
      ASSERT_TRUE(::tests::InvertTokens(*ref, d, *batch, true));
      ++d;
    }
  }

  {
    std::vector<duckdb::string_t> terms;
    std::vector<doc_id_t> docs;
    doc_id_t d = doc_limits::kMin;
    for (const bool v : vals) {
      const auto term = ::tests::BooleanTerm(v);
      terms.push_back(
        duckdb::string_t{term.data(), static_cast<uint32_t>(term.size())});
      docs.push_back(d++);
    }
    ASSERT_TRUE(blk->InvertKeywords([&](auto&& emit) {
      for (size_t i = 0; i < terms.size(); ++i) {
        emit(terms[i], docs[i]);
      }
    }));
  }

  ASSERT_EQ(ref->Dictionary().Size(), blk->Dictionary().Size());
  ASSERT_EQ(ref->Log().Size(), blk->Log().Size());
  AssertSameScatter(*ref, *blk, mem);
}

TEST(InverterNumericTest, UvfBlockMatchesStagedPairs) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};

  duckdb::Vector vec{duckdb::LogicalType::BIGINT};
  auto* slots = duckdb::FlatVector::GetDataMutable<int64_t>(vec);
  const int64_t values[] = {
    0, -1, 42, 1'000'000, std::numeric_limits<int64_t>::min(), 7, 7, -42};
  constexpr uint32_t kN = std::size(values);
  for (uint32_t i = 0; i < kN; ++i) {
    slots[i] = values[i];
  }
  duckdb::FlatVector::ValidityMutable(vec).SetInvalid(2);
  duckdb::FlatVector::ValidityMutable(vec).SetInvalid(5);
  duckdb::UnifiedVectorFormat fmt;
  vec.ToUnifiedFormat(fmt);

  const auto first = doc_limits::kMin;
  auto* uvf = inv.Emplace(1, NumericLayout::kNumbers, IndexFeatures::None);
  ASSERT_NE(nullptr, uvf);
  const auto* data = duckdb::UnifiedVectorFormat::GetData<int64_t>(fmt);
  ASSERT_TRUE(
    uvf->InvertNumericBlock(fmt, kN, first, [&](size_t j) { return data[j]; }));

  auto* ref = inv.Emplace(2, NumericLayout::kNumbers, IndexFeatures::None);
  ASSERT_NE(nullptr, ref);
  std::vector<int64_t> valid_vals;
  std::vector<doc_id_t> docs;
  for (uint32_t i = 0; i < kN; ++i) {
    if (i == 2 || i == 5) {
      continue;
    }
    valid_vals.push_back(values[i]);
    docs.push_back(first + i);
  }
  ASSERT_TRUE(ref->InvertNumerics<int64_t>([&](auto&& emit) {
    for (size_t j = 0; j < valid_vals.size(); ++j) {
      emit(valid_vals[j], docs[j]);
    }
  }));

  ASSERT_EQ(uvf->Dictionary().Size(), ref->Dictionary().Size());
  ASSERT_EQ(uvf->Log().Size(), ref->Log().Size());
  AssertSameScatter(*uvf, *ref, mem);

  duckdb::Vector base{duckdb::LogicalType::BIGINT};
  auto* base_slots = duckdb::FlatVector::GetDataMutable<int64_t>(base);
  base_slots[0] = 11;
  base_slots[1] = -3;
  base_slots[2] = 500;
  duckdb::SelectionVector sel{6};
  const uint32_t picks[] = {2, 0, 1, 0, 2, 2};
  for (uint32_t i = 0; i < 6; ++i) {
    sel.set_index(i, picks[i]);
  }
  base.Slice(sel, 6);
  duckdb::UnifiedVectorFormat dict_fmt;
  base.ToUnifiedFormat(dict_fmt);
  ASSERT_NE(duckdb::FlatVector::IncrementalSelectionVector(), dict_fmt.sel);

  auto* dict_field =
    inv.Emplace(3, NumericLayout::kNumbers, IndexFeatures::None);
  ASSERT_NE(nullptr, dict_field);
  const auto* dict_data =
    duckdb::UnifiedVectorFormat::GetData<int64_t>(dict_fmt);
  ASSERT_TRUE(dict_field->InvertNumericBlock(
    dict_fmt, 6, first, [&](size_t j) { return dict_data[j]; }));

  auto* dict_ref = inv.Emplace(4, NumericLayout::kNumbers, IndexFeatures::None);
  ASSERT_NE(nullptr, dict_ref);
  std::vector<int64_t> dict_vals;
  std::vector<doc_id_t> dict_docs;
  for (uint32_t i = 0; i < 6; ++i) {
    dict_vals.push_back(base_slots[picks[i]]);
    dict_docs.push_back(first + i);
  }
  ASSERT_TRUE(dict_ref->InvertNumerics<int64_t>([&](auto&& emit) {
    for (size_t j = 0; j < dict_vals.size(); ++j) {
      emit(dict_vals[j], dict_docs[j]);
    }
  }));

  ASSERT_EQ(dict_field->Dictionary().Size(), dict_ref->Dictionary().Size());
  ASSERT_EQ(dict_field->Log().Size(), dict_ref->Log().Size());
  AssertSameScatter(*dict_field, *dict_ref, mem);
}

std::vector<doc_id_t> Marks(const DocRanges& ranges) {
  std::vector<doc_id_t> marks;
  const auto* const last = ranges.LastBlock();
  const auto* block = last;
  do {
    block = block->next;
    marks.insert(marks.end(), block->marks, block->marks + block->size);
  } while (block != last);
  return marks;
}

TEST(DocRangesTest, KeepsConsecutiveRowsAsARange) {
  duckdb::ArenaAllocator arena{DefaultMemory()};
  DocRanges ranges;
  EXPECT_TRUE(ranges.Empty());
  EXPECT_TRUE(Rows(ranges).empty());
  for (const doc_id_t doc : {0, 1, 2, 2, 5, 7, 8, 8, 20}) {
    ranges.Push(arena, doc);
  }
  EXPECT_FALSE(ranges.Empty());
  EXPECT_EQ((std::vector<doc_id_t>{0, ~2, 5, 7, ~8, 20}), Marks(ranges));
  EXPECT_EQ((std::vector<doc_id_t>{0, 1, 2, 5, 7, 8, 20}), Rows(ranges));
  EXPECT_LE(6 * sizeof(doc_id_t), arena.SizeInBytes());
}

TEST(DocRangesTest, JoinsRangesThatTouch) {
  duckdb::ArenaAllocator arena{DefaultMemory()};
  DocRanges ranges;
  ranges.PushRange(arena, 3, 1);
  EXPECT_EQ((std::vector<doc_id_t>{3}), Marks(ranges));
  ranges.PushRange(arena, 4, 4);
  EXPECT_EQ((std::vector<doc_id_t>{3, ~7}), Marks(ranges));
  ranges.PushRange(arena, 8, 2);
  EXPECT_EQ((std::vector<doc_id_t>{3, ~9}), Marks(ranges));
  ranges.PushRange(arena, 11, 3);
  EXPECT_EQ((std::vector<doc_id_t>{3, ~9, 11, ~13}), Marks(ranges));
  EXPECT_EQ((std::vector<doc_id_t>{3, 4, 5, 6, 7, 8, 9, 11, 12, 13}),
            Rows(ranges));
  ranges.PushRange(arena, 14, 1);
  EXPECT_EQ((std::vector<doc_id_t>{3, ~9, 11, ~14}), Marks(ranges));
  ranges.PushRange(arena, 20, 2);
  EXPECT_EQ((std::vector<doc_id_t>{3, ~9, 11, ~14, 20, ~21}), Marks(ranges));
}

TEST(DocRangesTest, GrowsBesideAnotherListWithoutCopies) {
  constexpr doc_id_t kRows = 10'000;
  duckdb::ArenaAllocator arena{DefaultMemory()};
  DocRanges lists[2];
  std::vector<doc_id_t> expected[2];
  for (doc_id_t doc = 0; doc != kRows; ++doc) {
    lists[doc % 2].Push(arena, doc);
    expected[doc % 2].emplace_back(doc);
  }
  EXPECT_EQ(expected[0], Rows(lists[0]));
  EXPECT_EQ(expected[1], Rows(lists[1]));
  EXPECT_LT(arena.SizeInBytes(), kRows * sizeof(doc_id_t) * 5 / 4);
}

TEST(DocRangesTest, FollowsTheOrderOfASortedSegment) {
  for (const uint32_t rows : {10U, 1000U}) {
    SCOPED_TRACE(rows);
    std::vector<uint32_t> new2old(rows);
    std::iota(new2old.rbegin(), new2old.rend(), 0U);
    const auto order = MakeDocOrder(std::move(new2old));
    duckdb::ArenaAllocator arena{DefaultMemory()};
    DocRanges ranges;
    for (uint32_t row = 0; row != rows; ++row) {
      if (row % 3 != 0) {
        ranges.Push(arena, static_cast<doc_id_t>(row));
      }
    }
    std::vector<doc_id_t> expected;
    for (uint32_t doc = 0; doc != rows; ++doc) {
      if ((rows - 1 - doc) % 3 != 0) {
        expected.emplace_back(doc);
      }
    }
    std::vector<doc_id_t> moved;
    EXPECT_EQ(expected, Rows(ReorderedDocs(ranges, order, moved)));
  }
}

TEST(DocRangesTest, KnowsWhetherItHoldsEveryRow) {
  duckdb::ArenaAllocator arena{DefaultMemory()};
  const auto range = [&](doc_id_t first, uint32_t count) {
    DocRanges ranges;
    ranges.PushRange(arena, first, count);
    return ranges;
  };
  EXPECT_FALSE(DocRanges{}.Covers(0));
  EXPECT_FALSE(DocRanges{}.Covers(1));
  EXPECT_TRUE(range(0, 1).Covers(1));
  EXPECT_FALSE(range(0, 1).Covers(2));
  EXPECT_TRUE(range(0, 9).Covers(9));
  EXPECT_FALSE(range(0, 9).Covers(10));
  EXPECT_FALSE(range(1, 9).Covers(10));
  auto gap = range(0, 4);
  gap.PushRange(arena, 5, 5);
  EXPECT_FALSE(gap.Covers(10));
  EXPECT_TRUE(range(0, 2).Covers(2));
  auto ends = range(0, 1);
  ends.Push(arena, 9);
  EXPECT_FALSE(ends.Covers(10));
}

TEST(DocRangesTest, ReadsWhatWasPushedInBlocks) {
  std::mt19937 rng{7};
  for (const uint32_t longest : {1U, 3U, 300U, 5000U}) {
    SCOPED_TRACE(longest);
    duckdb::ArenaAllocator arena{DefaultMemory()};
    DocRanges ranges;
    std::vector<doc_id_t> expected;
    doc_id_t doc = 0;
    while (expected.size() < 20'000) {
      doc += static_cast<doc_id_t>(rng() % 3);
      const auto count = 1 + static_cast<uint32_t>(rng() % longest);
      if (rng() % 2 == 0) {
        ranges.PushRange(arena, doc, count);
      } else {
        for (uint32_t i = 0; i != count; ++i) {
          ranges.Push(arena, doc + static_cast<doc_id_t>(i));
        }
      }
      for (uint32_t i = 0; i != count; ++i) {
        expected.emplace_back(doc++);
      }
    }
    EXPECT_EQ(expected, Rows(ranges));
    doc_id_t block[doc_limits::kBlockSize];
    DocRangesCursor cursor{ranges};
    size_t read = 0;
    while (const auto n = cursor.NextDocs(block, nullptr)) {
      read += n;
      ASSERT_TRUE(n == doc_limits::kBlockSize || read == expected.size());
    }
    EXPECT_EQ(0, cursor.NextDocs(block, nullptr));
  }
}

TEST(MemberDocsTest, PushesFollowValidityAndDropRepeats) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto docs_of = inv.Docs(1, DictLayout::Json);

  duckdb::Vector vec{duckdb::LogicalType::BOOLEAN};
  auto* values = duckdb::FlatVector::GetDataMutable<bool>(vec);
  values[0] = true;
  values[1] = false;
  values[3] = true;
  duckdb::FlatVector::ValidityMutable(vec).SetInvalid(2);
  duckdb::SelectionVector sel{5};
  sel.set_index(0, 0);
  sel.set_index(1, 2);
  sel.set_index(2, 1);
  sel.set_index(3, 3);
  sel.set_index(4, 2);
  vec.Slice(sel, 5);
  duckdb::UnifiedVectorFormat fmt;
  vec.ToUnifiedFormat(fmt);

  const doc_id_t d = 10;
  docs_of.PushBools(fmt, 5, d);
  docs_of.PushNulls(fmt, 5, d);
  docs_of.Push(DictMember::JsonNulls, d + 7);
  docs_of.Push(DictMember::JsonNulls, d + 7);
  docs_of.PushAll(DictMember::Nulls, 2, d + 8);

  const auto docs = [&](DictMember member) {
    return Rows(inv.Docs(1, DictLayout::Json).Of(member));
  };
  EXPECT_EQ((std::vector<doc_id_t>{d + 2}), docs(DictMember::False));
  EXPECT_EQ((std::vector<doc_id_t>{d, d + 3}), docs(DictMember::True));
  EXPECT_EQ((std::vector<doc_id_t>{d + 1, d + 4, d + 8, d + 9}),
            docs(DictMember::Nulls));
  EXPECT_EQ((std::vector<doc_id_t>{d + 7}), docs(DictMember::JsonNulls));
  EXPECT_LT(0, inv.MemoryActive());
  inv.Reset();
  EXPECT_TRUE(docs(DictMember::Nulls).empty());
}

TEST(MemberDocsTest, FieldsHoldTheirLayoutsMembers) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  for (size_t layout = 0; layout != kDictLayouts; ++layout) {
    const auto dict_layout = static_cast<DictLayout>(layout);
    auto docs = inv.Docs(layout + 1, dict_layout);
    const auto value = [](DictMember member) {
      return static_cast<doc_id_t>(member);
    };
    for (const auto member : LayoutMembers(dict_layout)) {
      if (!IsTermMember(member)) {
        docs.Push(member, value(member));
      }
    }
    for (const auto member : LayoutMembers(dict_layout)) {
      if (IsTermMember(member)) {
        continue;
      }
      ASSERT_EQ((std::vector<doc_id_t>{value(member)}),
                Rows(inv.Docs(layout + 1, dict_layout).Of(member)));
    }
  }
}

TEST(InverterFieldTest, MemoryCountsAFieldsGrowthOnce) {
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  EXPECT_EQ(0, inv.MemoryActive());
  auto* field = inv.Emplace(1, StringLayout::kStrings, IndexFeatures::None);
  const auto insert = [&](doc_id_t first) {
    ASSERT_TRUE(field->InvertKeywords([&](auto&& emit) {
      for (doc_id_t doc = first; doc != first + 1000; ++doc) {
        const auto term = absl::StrCat(doc);
        emit(MakeTermView(term), doc);
      }
    }));
  };
  insert(0);
  const auto uncounted = inv.MemoryActive();
  inv.CountGrowth(*field);
  const auto counted = inv.MemoryActive();
  EXPECT_LE(uncounted + 1000 * sizeof(duckdb::string_t), counted);
  inv.CountGrowth(*field);
  EXPECT_EQ(counted, inv.MemoryActive());

  insert(1000);
  inv.CountGrowth(*field);
  EXPECT_LE(uncounted + 2000 * sizeof(duckdb::string_t), inv.MemoryActive());
  inv.Reset();
  EXPECT_EQ(0, inv.MemoryActive());
}

TEST(InverterFieldTest, MetaCarriesRequestedFeatures) {
  constexpr auto kFeatures =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;
  auto& mem = DefaultMemory();
  FieldsInverter inv{mem};
  auto* field = inv.Emplace(1, StringLayout::kStrings, kFeatures);
  EXPECT_EQ(kFeatures, field->Meta().index_features);
  EXPECT_EQ(IndexFeatures::None,
            inv.Emplace(2, StringLayout::kStrings, IndexFeatures::None)
              ->Meta()
              .index_features);

  auto batch = std::make_unique<TokenBatch>();
  batch->count = 1;
  batch->terms[0] = duckdb::string_t{"a", 1};
  batch->offs_start[0] = 0;
  batch->offs_end[0] = 1;
  ASSERT_TRUE(::tests::InvertTokens(*field, doc_limits::kMin, *batch, true));
  EXPECT_EQ(kFeatures, field->Meta().index_features);
}

TEST(InverterEndToEndTest, EmptyPositionalFieldWritesNoStreams) {
  constexpr field_id kKeyword = 1;
  constexpr field_id kText = 2;
  constexpr auto kTextFeatures =
    IndexFeatures::Freq | IndexFeatures::Pos | IndexFeatures::Offs;

  const auto run_case = [&](bool text_tokens) {
    ::tests::IndexDir dir{TestEnv::MemoryRoot()};
    auto writer = dir.Session();
    auto batch = std::make_unique<TokenBatch>();
    {
      auto& trx = writer;
      for (const std::string_view keyword : {"alpha", "beta"}) {
        auto doc = trx.Insert();
        const auto d = doc.DocId();
        const duckdb::string_t kw{keyword.data(),
                                  static_cast<uint32_t>(keyword.size())};
        ASSERT_TRUE(doc.WithField(kKeyword, StringLayout::kStrings,
                                  IndexFeatures::Freq, [&](FieldInverter& fld) {
                                    return fld.InvertKeywords(
                                      [&](auto&& emit) { emit(kw, d); });
                                  }));
        ASSERT_TRUE(
          doc.WithField(kText, StringLayout::kStrings, kTextFeatures,
                        [&](FieldInverter& fld) {
                          batch->count = 0;
                          if (text_tokens && keyword == "beta") {
                            size_t cursor = 0;
                            FillSplitBatch("quick fox", cursor,
                                           TokenLayout::TermsPosOffs, *batch);
                          }
                          const DocRun run{d, batch->count};
                          return fld.InvertBlock(*batch, DocRuns{{&run, 1}});
                        }));
      }
    }
    dir.Commit(writer);

    auto reader = dir.Read();
    const auto& segment = (reader)[0];
    ASSERT_NE(nullptr, segment.Field(kKeyword));
    const auto* text = segment.Field(kText);
    EXPECT_EQ(text_tokens, text != nullptr);
    if (text) {
      EXPECT_EQ(kTextFeatures, text->meta().index_features & kTextFeatures);
    }
    bool has_pos = false;
    bool has_pay = false;
    for (const auto& name : dir.Files()) {
      has_pos |= name.ends_with(".pos");
      has_pay |= name.ends_with(".pay");
    }
    EXPECT_EQ(text_tokens, has_pos);
    EXPECT_EQ(text_tokens, has_pay);
  };

  run_case(false);
  run_case(true);
}

}  // namespace
