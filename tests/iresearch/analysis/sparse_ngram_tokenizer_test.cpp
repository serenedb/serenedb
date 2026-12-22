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

#include "iresearch/analysis/sparse_ngram_tokenizer.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include <set>
#include <string>
#include <vector>

#include "iresearch/utils/icu/utf8_utils.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace {

std::set<std::string> Grams(std::initializer_list<std::string> grams) {
  return {grams};
}

std::set<std::string> Collect(std::string_view data, bool covering,
                              size_t max_ngram_length = 16) {
  auto stream = irs::analysis::SparseNGramTokenizer::Make(
    irs::analysis::SparseNGramTokenizer::Options{
      .max_ngram_length = max_ngram_length, .covering = covering},
    tests::MakeCtx());
  EXPECT_NE(nullptr, stream);
  std::set<std::string> out;
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun> /*runs*/) {
    EXPECT_FALSE(stream->Traits().explicit_pos);
    for (uint32_t i = 0; i < batch.count; ++i) {
      const auto& t = batch.terms[i];
      out.emplace(t.GetData(), t.GetSize());
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::Terms, collect};
  EXPECT_TRUE(stream->Fill(tests::ToStringT(data), sink.writer, {sink.layout}));
  sink.writer.Finish();
  return out;
}

TEST(sparse_ngram_tokenizer_test, consts) {
  static_assert("generate_sparse_ngrams" ==
                irs::Type<irs::analysis::SparseNGramTokenizer>::name());
}

TEST(sparse_ngram_tokenizer_test, attributes) {
  auto stream = irs::analysis::SparseNGramTokenizer::Make({}, tests::MakeCtx());
  ASSERT_NE(nullptr, stream);
  ASSERT_EQ(irs::Type<irs::analysis::SparseNGramTokenizer>::id(),
            stream->type());
  ASSERT_FALSE(stream->Traits().offsets);
}

TEST(sparse_ngram_tokenizer_test, all_ngrams_simple) {
  EXPECT_EQ(Collect("", false), Grams({}));
  EXPECT_EQ(Collect("he", false), Grams({}));
  EXPECT_EQ(Collect("hel", false), Grams({"hel"}));
  EXPECT_EQ(Collect("hell", false), Grams({"hel", "ell"}));
  EXPECT_EQ(Collect("hello world", false),
            Grams({"hel", "ell", "llo", "lo ", "o w", "lo w", " wo", "lo wo",
                   "wor", "orl", "worl", "rld"}));
}

TEST(sparse_ngram_tokenizer_test, covering_simple) {
  EXPECT_EQ(Collect("he", true), Grams({}));
  EXPECT_EQ(Collect("hel", true), Grams({"hel"}));
  EXPECT_EQ(Collect("hell", true), Grams({"hel", "ell"}));
  EXPECT_EQ(Collect("hello world", true),
            Grams({"hel", "ell", "llo", "rld", "worl", "lo wo"}));
}

TEST(sparse_ngram_tokenizer_test, high_byte_input_grams_are_substrings) {
  const std::string data = "\xCF\x89\xCF\x89\xD0\xB0\xD0\xB1 ab\xFF";
  for (const bool covering : {false, true}) {
    const auto grams = Collect(data, covering);
    ASSERT_FALSE(grams.empty());
    for (const auto& gram : grams) {
      SCOPED_TRACE(testing::Message() << "covering=" << covering);
      ASSERT_NE(std::string::npos, data.find(gram));
      ASSERT_GE(gram.size(), 3u);
      ASSERT_LE(gram.size(), 16u);
    }
  }
}

TEST(sparse_ngram_tokenizer_test, split_github_codesearch) {
  EXPECT_EQ(
    Collect("chester ", false),
    Grams({"che", "hes", "ches", "est", "chest", "ste", "ter", "ster", "er "}));
  EXPECT_EQ(Collect("chester ", true), Grams({"chest", "ster", "er "}));
  EXPECT_EQ(Collect("chester", true), Grams({"chest", "ster"}));
}

TEST(sparse_ngram_tokenizer_test, split_for_loop) {
  EXPECT_EQ(
    Collect("for(int i=42", false),
    Grams({"for", "or(", "for(", "r(i", "for(i", "(in", "int", "(int", "nt ",
           "t i", " i=", "t i=", "i=4", "t i=4", "nt i=4", "(int i=4", "=42"}));
  EXPECT_EQ(Collect("for(int i=42", true), Grams({"for(i", "(int i=4", "=42"}));
}

TEST(sparse_ngram_tokenizer_test, covering_subset_of_all) {
  const std::string_view code =
    "for (size_t i = 0; i < n; ++i) { sum += data[i] * data[i]; }";
  const auto all = Collect(code, false);
  for (size_t begin = 0; begin < code.size(); ++begin) {
    for (size_t len = 3; begin + len <= code.size(); ++len) {
      for (const auto& gram : Collect(code.substr(begin, len), true)) {
        EXPECT_TRUE(all.contains(gram))
          << "covering gram '" << gram << "' of substring '"
          << code.substr(begin, len) << "' missing from index grams";
      }
    }
  }
}

TEST(sparse_ngram_tokenizer_test, covering_max_ngram_length) {
  for (const auto max_len : {size_t{3}, size_t{5}, size_t{8}, size_t{16}}) {
    for (const auto& gram :
         Collect("abcdefghijklmnopqrstuvwxyz0123456789", true, max_len)) {
      EXPECT_LE(gram.size(), max_len);
    }
  }
}

TEST(sparse_ngram_tokenizer_test, all_ngrams_max_ngram_length) {
  for (const auto max_len : {size_t{3}, size_t{5}, size_t{16}}) {
    for (const auto& gram :
         Collect("abcdefghijklmnopqrstuvwxyz0123456789", false, max_len)) {
      EXPECT_LE(gram.size(), max_len);
    }
  }
}

TEST(sparse_ngram_tokenizer_test, increments) {
  auto stream = irs::analysis::SparseNGramTokenizer::Make({}, tests::MakeCtx());
  auto tokens = tests::Analyze(*stream, "hello world");
  ASSERT_TRUE(tokens.has_value());
  ASSERT_EQ(12, tokens->size());
  for (size_t i = 0; i < tokens->size(); ++i) {
    ASSERT_EQ(i + 1, (*tokens)[i].pos);
  }
}

TEST(sparse_ngram_tokenizer_test, reset_reuse) {
  auto stream = irs::analysis::SparseNGramTokenizer::Make({}, tests::MakeCtx());
  auto first = tests::AnalyzeTerms(*stream, "hello world");
  ASSERT_TRUE(first.has_value());
  ASSERT_EQ(12, first->size());
  auto second = tests::AnalyzeTerms(*stream, "hel");
  ASSERT_TRUE(second.has_value());
  ASSERT_EQ(std::vector<std::string>{"hel"}, *second);
}

}  // namespace

TEST(sparse_ngram_tokenizer_test, native_fills_match_pull) {
  std::string huge;
  for (size_t i = 0; i < 2000; ++i) {
    huge += "int x" + std::to_string(i) + " = " + std::to_string(i * 7) + ";\n";
  }
  const std::vector<std::string> values = {
    "",  "a", "ab", "abc", "for (int i = 0; i < n; i++)", std::string(30, 'a'),
    huge};

  for (const bool covering : {false, true}) {
    for (const size_t max_len : {size_t{4}, size_t{16}}) {
      irs::analysis::SparseNGramTokenizer::Options opts{
        .max_ngram_length = max_len, .covering = covering};
      auto pull_stream = irs::analysis::SparseNGramTokenizer::Make(
        irs::analysis::SparseNGramTokenizer::Options{opts}, tests::MakeCtx());
      auto fill_stream = irs::analysis::SparseNGramTokenizer::Make(
        irs::analysis::SparseNGramTokenizer::Options{opts}, tests::MakeCtx());
      for (const auto& v : values) {
        SCOPED_TRACE(testing::Message()
                     << "covering=" << covering << " max=" << max_len
                     << " value.size=" << v.size());
        auto pulled_tokens = tests::Analyze(*pull_stream, v);
        ASSERT_TRUE(pulled_tokens.has_value());
        std::vector<std::string> pulled;
        for (auto& t : *pulled_tokens) {
          pulled.push_back(std::move(t.term));
        }

        std::vector<std::string> filled;
        const auto collect = [&](irs::TokenBatch& batch,
                                 std::span<const irs::DocRun> /*runs*/) {
          for (uint32_t i = 0; i < batch.count; ++i) {
            const auto& t = batch.terms[i];
            filled.emplace_back(t.GetData(), t.GetSize());
          }
        };
        tests::FnTokenSink sink{irs::TokenLayout::TermsPos, collect};
        ASSERT_TRUE(fill_stream->Fill(v, sink.writer, {sink.layout}));
        sink.writer.Finish();

        ASSERT_EQ(pulled, filled);
      }
    }
  }
}

namespace {

struct RefGram {
  uint32_t begin;
  uint32_t end;
  bool operator==(const RefGram&) const = default;
};

uint32_t RefHash(const uint32_t* units, size_t window) {
  uint64_t a = uint64_t{units[0]} * 0xc6a4a7935bd1e995ULL +
               uint64_t{units[1]} * 0x228876a7198b743ULL;
  for (size_t k = 2; k < window; ++k) {
    a = a * 0xc6a4a7935bd1e995ULL + uint64_t{units[k]} * 0x228876a7198b743ULL;
  }
  return static_cast<uint32_t>(a + (~a >> 47));
}

struct RefUnits {
  std::vector<uint32_t> offsets;
  std::vector<uint32_t> values;
};

RefUnits RefSplitUnits(const std::string& s) {
  RefUnits units;
  const auto* const data = reinterpret_cast<const irs::byte_type*>(s.data());
  const auto* const end = data + s.size();
  for (size_t i = 0; i < s.size(); ++i) {
    if (irs::utf8_utils::IsContinuation(static_cast<uint8_t>(s[i]))) {
      continue;
    }
    const auto* it = data + i;
    units.offsets.push_back(static_cast<uint32_t>(i));
    units.values.push_back(irs::utf8_utils::ToChar32(it, end));
  }
  units.offsets.push_back(static_cast<uint32_t>(s.size()));
  return units;
}

std::vector<RefGram> RefSparseGrams(const std::string& s, size_t max_len,
                                    bool covering, size_t min_len = 3,
                                    size_t cutoff = 0) {
  struct Entry {
    uint32_t hash;
    uint32_t pos;
  };
  const size_t w = min_len - 1;
  const RefUnits units = RefSplitUnits(s);
  std::vector<RefGram> out;
  std::vector<Entry> stack;
  size_t head = 0;
  const auto emit = [&](size_t b, size_t e) {
    if (e - b >= cutoff) {
      out.push_back({units.offsets[b], units.offsets[e]});
    }
  };
  const size_t nunits = units.values.size();
  const size_t positions = nunits >= w ? nunits - w + 1 : 0;
  for (size_t i = 0; i < positions; ++i) {
    const Entry p{RefHash(units.values.data() + i, w),
                  static_cast<uint32_t>(i)};
    if (!covering) {
      const size_t min_pos = i + w - std::min(i + w, max_len);
      while (!stack.empty() && p.hash > stack.back().hash) {
        if (stack.back().pos < min_pos) {
          stack.clear();
          break;
        }
        emit(stack.back().pos, i + w);
        while (stack.size() > 1 &&
               stack.back().hash == stack[stack.size() - 2].hash) {
          stack.pop_back();
        }
        stack.pop_back();
      }
      if (!stack.empty() && stack.back().pos >= min_pos) {
        emit(stack.back().pos, i + w);
      }
      stack.push_back(p);
      continue;
    }
    if (stack.size() - head > 1 && i - stack[head].pos + w + 1 >= max_len) {
      emit(stack[head].pos, stack[head + 1].pos + w);
      ++head;
    }
    while (stack.size() > head && p.hash > stack.back().hash) {
      if (stack[head].hash == stack.back().hash) {
        emit(stack.back().pos, i + w);
        while (stack.size() - head > 1) {
          const size_t last = stack.back().pos + w;
          stack.pop_back();
          emit(stack.back().pos, last);
        }
      }
      stack.pop_back();
      if (head == stack.size()) {
        stack.clear();
        head = 0;
      }
    }
    stack.push_back(p);
  }
  if (covering) {
    while (stack.size() - head > 1) {
      const size_t last = stack.back().pos + w;
      stack.pop_back();
      emit(stack.back().pos, last);
    }
  }
  return out;
}

struct OffsetTok {
  std::string term;
  uint32_t start;
  uint32_t end;

  bool operator==(const OffsetTok&) const = default;
};

std::vector<OffsetTok> CollectWithOffsets(irs::analysis::Tokenizer& stream,
                                          std::string_view value) {
  std::vector<OffsetTok> out;
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun>) {
    for (uint32_t i = 0; i < batch.count; ++i) {
      const auto& term = batch.terms[i];
      out.push_back({std::string{term.GetData(), term.GetSize()},
                     batch.offs_start[i], batch.offs_end[i]});
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, collect};
  stream.Fill(tests::ToStringT(value), sink.writer, {sink.layout});
  sink.writer.Finish();
  return out;
}

std::string RandomText(size_t n, std::string_view alphabet, uint64_t seed) {
  std::string s(n, ' ');
  for (auto& c : s) {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    c = alphabet[(seed >> 40) % alphabet.size()];
  }
  return s;
}

}  // namespace

TEST(sparse_ngram_tokenizer_test, long_inputs_match_reference) {
  const std::vector<std::string> values = {
    RandomText(20000, "ab", 1),
    RandomText(20000, "abcdefgh", 2),
    RandomText(20000, std::string_view{"\x01\x7f\x80\xff xyz09", 10}, 3),
    std::string(9000, 'z'),
    RandomText(300, "ab", 4) + std::string(100, 'q') + RandomText(300, "cd", 5),
  };
  for (const bool covering : {false, true}) {
    for (const size_t max_len : {size_t{3}, size_t{16}, size_t{200}}) {
      auto stream = irs::analysis::SparseNGramTokenizer::Make(
        {.max_ngram_length = max_len, .covering = covering}, tests::MakeCtx());
      for (const auto& v : values) {
        SCOPED_TRACE(testing::Message() << "covering=" << covering << " max="
                                        << max_len << " size=" << v.size());
        const auto tokens = CollectWithOffsets(*stream, v);
        std::vector<RefGram> got;
        got.reserve(tokens.size());
        for (const auto& t : tokens) {
          ASSERT_EQ(v.substr(t.start, t.end - t.start), t.term);
          got.push_back({t.start, t.end});
        }
        ASSERT_EQ(RefSparseGrams(v, max_len, covering), got);
      }
    }
  }
}

TEST(sparse_ngram_tokenizer_test, min_length_and_cutoff_match_reference) {
  const std::vector<std::string> values = {
    "",
    "for",
    "hello world",
    RandomText(3000, "ab", 11),
    RandomText(3000, "abcdefgh ", 12),
    RandomText(3000, std::string_view{"\x01\x7f\x80\xff xyz09", 10}, 13),
    "日本語のテキストを分割する、"
    "日本語のテキストを分割する",
    std::string(500, 'z'),
  };
  for (const size_t min_len : {size_t{3}, size_t{4}, size_t{5}, size_t{7}}) {
    for (const size_t cutoff : {size_t{0}, min_len, min_len + 2}) {
      for (const bool covering : {false, true}) {
        for (const size_t max_len : {size_t{8}, size_t{16}, size_t{200}}) {
          if (max_len < min_len || cutoff > max_len) {
            continue;
          }
          auto stream = irs::analysis::SparseNGramTokenizer::Make(
            {.max_ngram_length = max_len,
             .covering = covering,
             .min_ngram_length = min_len,
             .min_cutoff_length = cutoff},
            tests::MakeCtx());
          for (const auto& v : values) {
            SCOPED_TRACE(testing::Message()
                         << "min=" << min_len << " cutoff=" << cutoff
                         << " covering=" << covering << " max=" << max_len
                         << " size=" << v.size());
            const auto tokens = CollectWithOffsets(*stream, v);
            std::vector<RefGram> got;
            got.reserve(tokens.size());
            for (const auto& t : tokens) {
              ASSERT_EQ(v.substr(t.start, t.end - t.start), t.term);
              got.push_back({t.start, t.end});
            }
            ASSERT_EQ(RefSparseGrams(v, max_len, covering, min_len, cutoff),
                      got);
          }
        }
      }
    }
  }
}

TEST(sparse_ngram_tokenizer_test, min_length_covering_subset_of_all) {
  const std::string code =
    "for (size_t i = 0; i < n; ++i) { sum += data[i] * data[i]; }";
  for (const size_t min_len : {size_t{4}, size_t{5}}) {
    auto all_stream = irs::analysis::SparseNGramTokenizer::Make(
      {.max_ngram_length = 16, .min_ngram_length = min_len}, tests::MakeCtx());
    auto cover_stream = irs::analysis::SparseNGramTokenizer::Make(
      {.max_ngram_length = 16, .covering = true, .min_ngram_length = min_len},
      tests::MakeCtx());
    const auto all_terms = tests::AnalyzeTerms(*all_stream, code);
    ASSERT_TRUE(all_terms.has_value());
    const std::set<std::string> all{all_terms->begin(), all_terms->end()};
    for (size_t begin = 0; begin < code.size(); ++begin) {
      for (size_t len = min_len; begin + len <= code.size(); ++len) {
        const auto part = code.substr(begin, len);
        const auto grams = tests::AnalyzeTerms(*cover_stream, part);
        ASSERT_TRUE(grams.has_value());
        for (const auto& gram : *grams) {
          ASSERT_GE(gram.size(), min_len);
          ASSERT_TRUE(all.contains(gram))
            << "min=" << min_len << " covering gram '" << gram
            << "' of substring '" << part << "' missing from index grams";
        }
      }
    }
  }
}

TEST(sparse_ngram_tokenizer_test, column_fill_matches_per_value) {
  auto stream = irs::analysis::SparseNGramTokenizer::Make({}, tests::MakeCtx());
  auto per_value =
    irs::analysis::SparseNGramTokenizer::Make({}, tests::MakeCtx());

  const std::vector<std::string> base = {
    "", "a", "ab", "abc", "for (int i = 0; i < n; i++)", std::string(30, 'a')};
  std::vector<std::string> values;
  for (size_t i = 0; i < 360; ++i) {
    values.push_back(base[i % base.size()]);
  }

  struct Tok {
    std::string term;
    uint32_t start;
    uint32_t end;
    bool operator==(const Tok&) const = default;
  };
  size_t total = 0;
  std::vector<std::vector<Tok>> expected(values.size());
  for (size_t v = 0; v < values.size(); ++v) {
    auto tokens = CollectWithOffsets(*per_value, values[v]);
    for (auto& t : tokens) {
      expected[v].push_back({std::move(t.term), t.start, t.end});
    }
    total += expected[v].size();
  }
  ASSERT_GT(total, 2 * irs::TokenBatch::kCapacity);

  std::vector<duckdb::string_t> vals;
  for (size_t i = 0; i < values.size(); ++i) {
    vals.emplace_back(values[i].data(),
                      static_cast<uint32_t>(values[i].size()));
  }
  std::vector<std::vector<Tok>> got(values.size());
  const auto collect = [&](irs::TokenBatch& batch,
                           std::span<const irs::DocRun> runs) {
    uint32_t tok = 0;
    for (const auto& run : runs) {
      for (uint32_t j = 0; j < run.ntokens; ++j, ++tok) {
        const auto& t = batch.terms[tok];
        got[run.doc - 1].push_back({std::string{t.GetData(), t.GetSize()},
                                    batch.offs_start[tok],
                                    batch.offs_end[tok]});
      }
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, collect};
  tests::FillColumn(*stream, vals, 1, sink.writer, sink.layout);
  sink.writer.Finish();

  for (size_t v = 0; v < values.size(); ++v) {
    SCOPED_TRACE(testing::Message() << "doc=" << v + 1);
    ASSERT_EQ(expected[v], got[v]);
  }
}

TEST(sparse_ngram_tokenizer_test, memory_usage_accounts_scratch) {
  auto stream = irs::analysis::SparseNGramTokenizer::Make({}, tests::MakeCtx());
  ASSERT_NE(nullptr, stream);
  EXPECT_EQ(0, stream->MemoryUsage());
  ASSERT_TRUE(tests::Analyze(*stream, "hello world").has_value());
  EXPECT_GT(stream->MemoryUsage(), 0);
}
