////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/analysis/wildcard_tokenizer.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/filters/wildcard_ngram_filter.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <map>
#include <ranges>
#include <span>

#include "filter_test_case_base.hpp"
#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "phrase_families.hpp"
#include "tests_param.hpp"
#include "tests_shared.hpp"
#include "token_sink_utils.hpp"

namespace {

struct WildcardField final {
  irs::field_id Id() const { return id; }

  irs::analysis::Tokenizer& GetTokens() const { return *analyzer; }

  std::string_view Value() const noexcept { return value; }

  bool Write(duckdb::WriteStream& out) const {
    irs::ValueAnalyzer value_analyzer{TestAlloc()};
    irs::ValueTokens tokens{TestAlloc()};
    if (value_analyzer.Analyze(*analyzer, tests::ToStringT(value), tokens) &&
        !tokens.store().empty()) {
      out.WriteData(tokens.store().data(), tokens.store().size());
    }
    return true;
  }

  irs::IndexFeatures GetIndexFeatures() const noexcept {
    return irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  }

  mutable irs::analysis::WildcardTokenizer* analyzer{};
  std::string_view value;
  irs::field_id id{};
};

inline constexpr irs::field_id kStoreId = 1;

inline constexpr irs::field_id kTextId = 2;
inline constexpr irs::field_id kFieldId = 3;
inline constexpr irs::field_id kOtherId = 4;

// Build a ByWildcardNGram for the given field and SQL LIKE pattern.
// `store_field_id` is wired to kStoreId so the filter's per-doc point
// access lands on the cs column written below in the `query` test.
irs::ByWildcardNGram MakeFilter(irs::field_id field, std::string_view pattern,
                                irs::analysis::WildcardTokenizer& analyzer,
                                bool has_positions = true) {
  irs::ByWildcardNGram filter{TestAccount()};
  *filter.mutable_field_id() = field;
  *filter.mutable_options() = irs::ByWildcardNGramOptions{
    TestAccount(), pattern, analyzer, has_positions, false};
  filter.mutable_options()->store_field_id = kStoreId;
  return filter;
}

irs::ByWildcardNGramOptions MakeRegexpOptions(
  std::string_view pattern, irs::analysis::WildcardTokenizer& analyzer,
  bool has_positions = true,
  irs::RegexpSyntax syntax = irs::RegexpSyntax::Perl) {
  return {
    TestAccount(), irs::ViewCast<irs::byte_type>(pattern),
    syntax,        analyzer,
    has_positions, false,
  };
}

irs::ByWildcardNGram MakeRegexpFilter(
  irs::field_id field, std::string_view pattern,
  irs::analysis::WildcardTokenizer& analyzer, bool has_positions = true,
  irs::RegexpSyntax syntax = irs::RegexpSyntax::Perl) {
  irs::ByWildcardNGram filter{TestAccount()};
  *filter.mutable_field_id() = field;
  *filter.mutable_options() =
    MakeRegexpOptions(pattern, analyzer, has_positions, syntax);
  filter.mutable_options()->store_field_id = kStoreId;
  return filter;
}

class WildcardIndex : public tests::FamilyIndex {
 public:
  WildcardIndex(std::span<const std::string_view> values,
                irs::analysis::WildcardTokenizer& analyzer,
                std::shared_ptr<tests::IndexDir> dir)
    : _owned{std::move(dir)} {
    _dir = *_owned;
    auto writer = _dir.Session(tests::IndexOptions{});
    WildcardField field;
    field.id = kTextId;
    field.analyzer = &analyzer;
    auto& ctx = writer;
    for (const auto value : values) {
      field.value = value;
      auto doc = ctx.Insert();
      EXPECT_TRUE(tests::InsertField(doc, field));
      irs::tests::StoreFieldAt(*doc.Columns(), kStoreId, doc.DocId(), field);
    }
    _dir.Commit(writer);
    Open();
  }

 private:
  std::shared_ptr<tests::IndexDir> _owned;
};

std::vector<irs::doc_id_t> Keys(
  const std::map<irs::doc_id_t, irs::score_t>& scores) {
  return std::ranges::to<std::vector>(std::views::keys(scores));
}

irs::ByPhraseOptions::PhrasePart PrefixPart(irs::bytes_view term) {
  irs::ByPrefixOptions options{TestAccount()};
  options.term = term;
  return options;
}

irs::ByPhraseOptions::PhrasePart OnlyPart(const irs::WildcardGrams& grams) {
  if (grams.size() != 1 || grams.Grams(0).size() != 1) {
    return irs::ByTermOptions{TestAccount()};
  }
  const auto term = grams.Grams(0).front().AsBytesView();
  if (grams.Prefix(0)) {
    return PrefixPart(term);
  }
  return irs::TermOptions(TestAccount(), term);
}

}  // namespace

// ---------------------------------------------------------------------------
// ByWildcardNGramOptions unit tests
// ---------------------------------------------------------------------------

TEST(WildcardNGramFilterOptionsTest, default_ctor) {
  irs::ByWildcardNGramOptions opts{TestAccount()};
  EXPECT_TRUE(opts.pattern.empty());
  EXPECT_EQ(irs::GramQuery{TestAccount()}, opts.query);
  EXPECT_EQ(0U, opts.grams.size());
  EXPECT_FALSE(opts.has_pos);
  EXPECT_EQ(nullptr, opts.matcher);
}

TEST(WildcardNGramFilterOptionsTest, like_is_a_regexp) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  EXPECT_TRUE(irs::ByWildcardNGramOptions(TestAccount(), "a\\%b%c_", analyzer,
                                          true, false) ==
              MakeRegexpOptions(R"((?s)\Aa%b.*c.\z)", analyzer));

  const irs::ByWildcardNGramOptions prefix{TestAccount(), "abc%", analyzer,
                                           false, false};
  EXPECT_EQ(R"("\xffabc")", irs::ToString(prefix.query));
  EXPECT_NE(nullptr, prefix.matcher);
  EXPECT_EQ(prefix.query, MakeRegexpOptions("abc.*", analyzer, false).query);
}

TEST(WildcardNGramFilterOptionsTest, short_pieces) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  const auto part = [&](std::string_view like) {
    const irs::ByWildcardNGramOptions opts{TestAccount(), like, analyzer, false,
                                           false};
    EXPECT_EQ(nullptr, opts.matcher) << like;
    EXPECT_EQ(1U, opts.grams.size()) << like;
    EXPECT_EQ(1U, opts.grams.Grams(0).size()) << like;
    return OnlyPart(opts.grams);
  };
  EXPECT_EQ(PrefixPart(irs::ViewCast<irs::byte_type>(std::string_view{"\xFF"
                                                                      "a"})),
            part("a%"));
  EXPECT_EQ(
    irs::ByPhraseOptions::PhrasePart{irs::TermOptions(
      TestAccount(), irs::ViewCast<irs::byte_type>(std::string_view{"a\xFF"}))},
    part("%a"));
  EXPECT_EQ(PrefixPart(irs::ViewCast<irs::byte_type>(std::string_view{"a"})),
            part("%a%"));
  EXPECT_EQ(
    irs::ByPhraseOptions::PhrasePart{irs::ByPrefixOptions{TestAccount()}},
    part("%"));
  EXPECT_EQ(irs::ByPhraseOptions::PhrasePart{irs::TermOptions(
              TestAccount(),
              irs::ViewCast<irs::byte_type>(std::string_view{"\xFF\xFF"}))},
            part(""));

  const irs::ByWildcardNGramOptions any{TestAccount(), "_%", analyzer, true,
                                        false};
  EXPECT_EQ(irs::GramQuery{TestAccount()}, any.query);
  EXPECT_NE(nullptr, any.matcher);

  const auto gram = [](std::string_view term) {
    return irs::ByPhraseOptions::PhrasePart{
      irs::TermOptions(TestAccount(), irs::ViewCast<irs::byte_type>(term))};
  };
  EXPECT_EQ(gram("\xFF"
                 "bc"),
            part("bc%"));
  EXPECT_EQ(gram("bc\xFF"), part("%bc"));
  EXPECT_EQ(gram("bcd"), part("%bcd%"));
  EXPECT_EQ(gram("\xFF"
                 "b\xFF"),
            part("b"));
  EXPECT_EQ(PrefixPart(irs::ViewCast<irs::byte_type>(std::string_view{"bc"})),
            part("%bc%"));

  for (const std::string_view like : {"bcd%", "%bcd", "%bcde%", "bc"}) {
    EXPECT_NE(nullptr, irs::ByWildcardNGramOptions(TestAccount(), like,
                                                   analyzer, false, false)
                         .matcher)
      << like;
    EXPECT_EQ(nullptr, irs::ByWildcardNGramOptions(TestAccount(), like,
                                                   analyzer, true, false)
                         .matcher)
      << like;
  }
  for (const std::string_view like : {"%b%c%", "b_d"}) {
    EXPECT_NE(nullptr, irs::ByWildcardNGramOptions(TestAccount(), like,
                                                   analyzer, false, false)
                         .matcher)
      << like;
    EXPECT_NE(nullptr, irs::ByWildcardNGramOptions(TestAccount(), like,
                                                   analyzer, true, false)
                         .matcher)
      << like;
  }

  irs::analysis::WildcardTokenizer two{TestAccount(), nullptr, 2};
  EXPECT_EQ(nullptr, irs::ByWildcardNGramOptions(TestAccount(), "%bc%", two,
                                                 false, false)
                       .matcher);
  EXPECT_NE(nullptr,
            irs::ByWildcardNGramOptions(TestAccount(), "bc%", two, false, false)
              .matcher);
  irs::analysis::WildcardTokenizer four{TestAccount(), nullptr, 4};
  EXPECT_EQ(nullptr, irs::ByWildcardNGramOptions(TestAccount(), "bcd%", four,
                                                 false, false)
                       .matcher);
  EXPECT_NE(nullptr, irs::ByWildcardNGramOptions(TestAccount(), "bcde%", four,
                                                 false, false)
                       .matcher);
}

TEST(WildcardNGramFilterOptionsTest, byte_pieces_on_character_grams) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  const auto part = [&](std::string_view like) {
    const irs::ByWildcardNGramOptions opts{TestAccount(), like, analyzer, false,
                                           true};
    EXPECT_NE(nullptr, opts.matcher) << like;
    EXPECT_EQ(1U, opts.grams.size()) << like;
    EXPECT_EQ(1U, opts.grams.Grams(0).size()) << like;
    return OnlyPart(opts.grams);
  };
  const auto prefix = [](std::string_view term) {
    return PrefixPart(irs::ViewCast<irs::byte_type>(term));
  };
  EXPECT_EQ(prefix("bc"), part("\xA9"
                               "bc%"));
  EXPECT_EQ(prefix("ab"), part("%ab\xC3"));
  EXPECT_EQ(
    irs::ByPhraseOptions::PhrasePart{irs::ByPrefixOptions{TestAccount()}},
    part("%\xA9"));
}

TEST(WildcardNGramFilterOptionsTest, equality_empty) {
  irs::ByWildcardNGramOptions a{TestAccount()};
  irs::ByWildcardNGramOptions b{TestAccount()};
  EXPECT_TRUE(a == b);
}

TEST(WildcardNGramFilterOptionsTest, equality_with_matcher) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  irs::ByWildcardNGramOptions a{TestAccount(), "foo%bar", analyzer, true,
                                false};
  irs::ByWildcardNGramOptions b{TestAccount(), "foo%bar", analyzer, true,
                                false};
  EXPECT_TRUE(a == b);

  irs::ByWildcardNGramOptions c{TestAccount(), "foo%baz", analyzer, true,
                                false};
  EXPECT_FALSE(a == c);
}

TEST(WildcardNGramFilterOptionsTest, equality_different_has_pos) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  irs::ByWildcardNGramOptions a{TestAccount(), "foo_bar", analyzer, true,
                                false};
  irs::ByWildcardNGramOptions b{TestAccount(), "foo_bar", analyzer, false,
                                false};
  EXPECT_FALSE(a == b);
}

TEST(WildcardNGramFilterOptionsTest, equality_different_bytes) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  irs::ByWildcardNGramOptions text{TestAccount(), "foo%bar", analyzer, true,
                                   false};
  irs::ByWildcardNGramOptions bytes{TestAccount(), "foo%bar", analyzer, true,
                                    true};
  ASSERT_EQ(text.pattern, bytes.pattern);
  EXPECT_FALSE(text == bytes);
}

TEST(WildcardNGramFilterOptionsTest, equality_different_store_field) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  irs::ByWildcardNGramOptions a{TestAccount(), "foo%bar", analyzer, true,
                                false};
  irs::ByWildcardNGramOptions b{TestAccount(), "foo%bar", analyzer, true,
                                false};
  b.store_field_id = 7;
  EXPECT_FALSE(a == b);
}

TEST(WildcardNGramFilterOptionsTest, equality_different_gram_size) {
  irs::analysis::WildcardTokenizer trigrams{TestAccount(), nullptr, 3};
  irs::analysis::WildcardTokenizer pentagrams{TestAccount(), nullptr, 5};

  irs::ByWildcardNGramOptions a{TestAccount(), "foo%bar", trigrams, true,
                                false};
  irs::ByWildcardNGramOptions b{TestAccount(), "foo%bar", pentagrams, true,
                                false};
  ASSERT_EQ(a.pattern, b.pattern);
  ASSERT_NE(a.query, b.query);
  EXPECT_FALSE(a == b);
}

TEST(WildcardNGramFilterOptionsTest, one_null_matcher) {
  // One options has a matcher (because of '_'), the other doesn't
  // (pure prefix) -- they must not be equal.
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  irs::ByWildcardNGramOptions with_matcher{TestAccount(), "a_c", analyzer, true,
                                           false};
  irs::ByWildcardNGramOptions no_matcher{TestAccount(), "abc%", analyzer, true,
                                         false};

  EXPECT_NE(with_matcher.matcher, nullptr);
  EXPECT_EQ(no_matcher.matcher, nullptr);
  EXPECT_FALSE(with_matcher == no_matcher);
}

TEST(WildcardNGramFilterOptionsTest, pattern_past_default_budget_is_verified) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};
  constexpr size_t kUnits = 600'000;
  std::string pattern = "abc";
  pattern.append(kUnits, '_');
  pattern += "xyz";

  irs::ByWildcardNGramOptions opts{TestAccount(), pattern, analyzer, true,
                                   false};
  ASSERT_NE(nullptr, opts.matcher);

  re2::RE2::Options small;
  small.set_log_errors(false);
  small.set_max_mem(int64_t{64} << 20);
  EXPECT_FALSE(
    re2::RE2(irs::ViewCast<char>(irs::bytes_view{opts.pattern}), small).ok());

  std::string text = "abc";
  for (size_t i = 0; i != kUnits; ++i) {
    text += "\xD0\xB6";
  }
  text += "xyz";
  EXPECT_TRUE(re2::RE2::FullMatch(text, *opts.matcher));
  text.erase(3, 2);
  EXPECT_FALSE(re2::RE2::FullMatch(text, *opts.matcher));
}

// ---------------------------------------------------------------------------
// ByWildcardNGram unit tests
// ---------------------------------------------------------------------------

TEST(WildcardNGramFilterTest, ctor) {
  irs::ByWildcardNGram q{TestAccount()};
  EXPECT_EQ(irs::Type<irs::ByWildcardNGram>::id(), q.type());
  EXPECT_EQ(irs::ByWildcardNGramOptions{TestAccount()}, q.options());
  EXPECT_EQ(irs::field_limits::invalid(), q.field_id());
  EXPECT_EQ(irs::kNoBoost, q.GetBoost());
}

TEST(WildcardNGramFilterTest, equal) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  auto q = MakeFilter(kFieldId, "foo_bar", analyzer);
  auto q_same = MakeFilter(kFieldId, "foo_bar", analyzer);
  auto q_diff_field = MakeFilter(kOtherId, "foo_bar", analyzer);
  auto q_diff_pattern = MakeFilter(kFieldId, "foo_baz", analyzer);

  EXPECT_EQ(q, q_same);
  EXPECT_NE(q, q_diff_field);
  EXPECT_NE(q, q_diff_pattern);
}

// ---------------------------------------------------------------------------
// Integration tests: build an in-memory index and run queries
// ---------------------------------------------------------------------------

TEST(WildcardNGramFilterTest, query) {
  // Documents indexed under field "text" (1-indexed doc_ids):
  //  doc 1: "foobar"
  //  doc 2: "foobaz"
  //  doc 3: "xyz123"
  //  doc 4: "hello"
  //  doc 5: "world"
  static constexpr irs::field_id kField = kTextId;
  static constexpr std::string_view kValues[] = {
    "foobar", "foobaz", "xyz123", "hello", "world",
  };
  static constexpr irs::doc_id_t kBase = irs::doc_limits::min();

  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};

  {
    auto writer = dir.Session(tests::IndexOptions{});
    WildcardField field;
    field.id = kField;
    field.analyzer = &analyzer;

    auto& ctx = writer;
    for (auto v : kValues) {
      field.value = v;
      auto doc = ctx.Insert();
      ASSERT_TRUE(tests::InsertField(doc, field));
      auto* cs = doc.Columns();
      ASSERT_NE(nullptr, cs);
      irs::tests::StoreFieldAt(*cs, kStoreId, doc.DocId(), field);
    }
    dir.Commit(writer);
  }

  auto reader = dir.Read();
  ASSERT_EQ(std::size(kValues), reader.LiveDocs());

  // Execute a filter and return matched doc_ids across all segments.
  auto execute = [&](const irs::ByWildcardNGram& q) {
    tests::PreparedFilter prepared{q, reader, nullptr};

    std::vector<irs::doc_id_t> result;
    std::vector<irs::doc_id_t> probed;
    for (size_t i = 0, n = prepared.size(); i < n; ++i) {
      auto docs = prepared.Execute(i);
      while (!irs::doc_limits::eof(docs->Next())) {
        result.push_back(docs->Value());
      }
      const auto* query = prepared.Query(i);
      if (!query || irs::QueryBuilder::IsEmpty(*query)) {
        continue;
      }
      const auto end =
        static_cast<irs::doc_id_t>(irs::doc_limits::min() + reader[i].Docs());
      irs::PlanMemory plan_memory{TestAlloc().Budget()};
      auto probe =
        query->PlanProbe({.memory = plan_memory}, end - irs::doc_limits::min());
      if (!probe) {
        continue;
      }
      for (auto doc = irs::doc_limits::min(); doc < end; ++doc) {
        if (probe->Probe(doc) == doc) {
          probed.push_back(doc);
        }
      }
    }
    EXPECT_EQ(result, probed);
    return result;
  };

  auto ids = [](std::initializer_list<int> offsets) {
    std::vector<irs::doc_id_t> v;
    for (int off : offsets) {
      v.push_back(kBase + off);
    }
    return v;
  };

  EXPECT_EQ(ids({0, 1, 2, 3, 4}), execute(MakeFilter(kField, "%", analyzer)));

  EXPECT_EQ(ids({0, 1}), execute(MakeFilter(kField, "foo%", analyzer)));
  EXPECT_EQ(ids({2}), execute(MakeFilter(kField, "xyz%", analyzer)));
  EXPECT_EQ(ids({3}), execute(MakeFilter(kField, "hel%", analyzer)));

  EXPECT_EQ(ids({0}), execute(MakeFilter(kField, "%bar", analyzer)));
  EXPECT_EQ(ids({1}), execute(MakeFilter(kField, "%baz", analyzer)));
  EXPECT_EQ(ids({2}), execute(MakeFilter(kField, "%123", analyzer)));

  EXPECT_EQ(ids({3}), execute(MakeFilter(kField, "hello", analyzer)));
  EXPECT_EQ(ids({4}), execute(MakeFilter(kField, "world", analyzer)));
  EXPECT_EQ(ids({0}), execute(MakeFilter(kField, "foobar", analyzer)));

  EXPECT_EQ(ids({0}), execute(MakeFilter(kField, "foo_ar", analyzer)));
  EXPECT_EQ(ids({1}), execute(MakeFilter(kField, "foo_az", analyzer)));
  EXPECT_EQ(ids({0, 1}), execute(MakeFilter(kField, "foo_a_", analyzer)));
  EXPECT_EQ(ids({3}), execute(MakeFilter(kField, "_ello", analyzer)));
  EXPECT_EQ(ids({4}), execute(MakeFilter(kField, "wor__", analyzer)));

  EXPECT_EQ(ids({0}), execute(MakeFilter(kField, "f%r", analyzer)));
  EXPECT_EQ(ids({1}), execute(MakeFilter(kField, "f%z", analyzer)));

  EXPECT_EQ(ids({}), execute(MakeFilter(kField, "nope%", analyzer)));
  EXPECT_EQ(ids({}), execute(MakeFilter(kField, "%qqq%", analyzer)));
  EXPECT_EQ(ids({}), execute(MakeFilter(kField, "fo_x%", analyzer)));

  EXPECT_EQ(ids({0, 1}), execute(MakeFilter(kField, "f%", analyzer)));
  EXPECT_EQ(ids({0}), execute(MakeFilter(kField, "%r", analyzer)));
  EXPECT_EQ(ids({0, 1, 3, 4}), execute(MakeFilter(kField, "%o%", analyzer)));
  EXPECT_EQ(ids({3, 4}), execute(MakeFilter(kField, "%l_%", analyzer)));
  EXPECT_EQ(ids({}), execute(MakeFilter(kField, "", analyzer)));

  EXPECT_EQ(ids({0, 1}), execute(MakeFilter(kField, "foo%", analyzer, false)));
  EXPECT_EQ(ids({0}), execute(MakeFilter(kField, "foo_ar", analyzer, false)));
  EXPECT_EQ(ids({0, 1}), execute(MakeFilter(kField, "f%", analyzer, false)));
  EXPECT_EQ(ids({0, 1, 3, 4}),
            execute(MakeFilter(kField, "%o%", analyzer, false)));
  EXPECT_EQ(ids({0, 1}), execute(MakeFilter(kField, "%foo%", analyzer, false)));

  {
    tests::sort::Boost sort;
    const auto scored = [&](const irs::ByWildcardNGram& q) {
      tests::PreparedFilter prepared{q, reader, &sort};
      std::vector<irs::doc_id_t> result;
      for (size_t i = 0, n = prepared.size(); i < n; ++i) {
        auto docs = prepared.Execute(i);
        while (!irs::doc_limits::eof(docs->Next())) {
          result.push_back(docs->Value());
        }
      }
      return result;
    };

    auto present = MakeFilter(kField, "fooba_", analyzer);
    ASSERT_NE(nullptr, present.options().matcher);
    EXPECT_EQ(ids({0, 1}), scored(present));

    auto absent = MakeFilter(kField, "fooba_", analyzer);
    absent.mutable_options()->store_field_id = kOtherId;
    EXPECT_EQ(ids({}), scored(absent));
  }
}

TEST(WildcardNGramFilterTest, without_matcher_returns_candidates) {
  static constexpr std::string_view kValues[]{"foobaz", "bazfoo", "hello"};
  static constexpr irs::doc_id_t kBase = irs::doc_limits::min();

  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};
  tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                      TestEnv::MemoryRoot()};
  {
    auto writer = dir.Session(tests::IndexOptions{});
    WildcardField field;
    field.id = kTextId;
    field.analyzer = &analyzer;
    auto& ctx = writer;
    for (auto v : kValues) {
      field.value = v;
      auto doc = ctx.Insert();
      ASSERT_TRUE(tests::InsertField(doc, field));
      auto* cs = doc.Columns();
      ASSERT_NE(nullptr, cs);
      irs::tests::StoreFieldAt(*cs, kStoreId, doc.DocId(), field);
    }
    dir.Commit(writer);
  }
  auto reader = dir.Read();

  const auto execute = [&](const irs::Filter& q) {
    tests::PreparedFilter prepared{q, reader, nullptr};
    std::vector<irs::doc_id_t> result;
    for (size_t i = 0, n = prepared.size(); i < n; ++i) {
      auto docs = prepared.Execute(i);
      while (!irs::doc_limits::eof(docs->Next())) {
        result.push_back(docs->Value() - kBase);
      }
    }
    return result;
  };
  using Docs = std::vector<irs::doc_id_t>;

  auto like = MakeFilter(kTextId, "%baz%foo%", analyzer, false);
  ASSERT_NE(nullptr, like.options().matcher);
  EXPECT_EQ(Docs{1}, execute(like));
  like.mutable_options()->store_field_id = kOtherId;
  EXPECT_EQ(Docs{}, execute(like));
  like.mutable_options()->store_field_id = irs::field_limits::invalid();
  EXPECT_EQ((Docs{0, 1}), execute(like));
  like.mutable_options()->matcher = nullptr;
  EXPECT_EQ((Docs{0, 1}), execute(like));
  like.mutable_options()->store_field_id = kStoreId;
  EXPECT_EQ((Docs{0, 1}), execute(like));

  auto regexp = MakeRegexpFilter(kTextId, ".*baz.*foo.*", analyzer, false);
  ASSERT_NE(nullptr, regexp.options().matcher);
  EXPECT_EQ(Docs{1}, execute(regexp));
  regexp.mutable_options()->matcher = nullptr;
  EXPECT_EQ((Docs{0, 1}), execute(regexp));
}

TEST(WildcardNGramFilterTest, every_plan_family_checks_the_candidates) {
  static constexpr std::string_view kValues[]{"foobar",  "foox",  "foo", "xfoo",
                                              "barfoo1", "hello", "zoo", "oxo"};
  using Docs = std::vector<irs::doc_id_t>;
  const std::pair<std::string_view, Docs> cases[]{
    {"%foo_", {1, 4}},
    {"%o_", {1, 2, 3, 4, 6}},
  };
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};
  for (const auto& dir : {tests::kMemoryDirParam, tests::kDirParams[2]}) {
    SCOPED_TRACE(dir.name);
    const WildcardIndex index{kValues, analyzer, dir.factory(nullptr)};
    for (const auto& [pattern, expected] : cases) {
      SCOPED_TRACE(pattern);
      const auto filter = MakeFilter(kTextId, pattern, analyzer, false);
      ASSERT_NE(nullptr, filter.options().matcher);
      const auto families = index.Run(filter);
      EXPECT_EQ(expected.size(), families.count);
      EXPECT_EQ(expected, families.docs);
      EXPECT_EQ(expected, families.fill);
      EXPECT_EQ(expected, families.probe);
      EXPECT_EQ(expected, Keys(families.hits));
      EXPECT_EQ(expected, Keys(families.fill_scores));
      EXPECT_EQ(expected, Keys(families.probe_scores));
      EXPECT_EQ(expected.size(), families.top_total);
      EXPECT_EQ(expected, index.Docs(filter));
      EXPECT_EQ(expected, Keys(index.ScoresBy(irs::BM25{}, filter)));
    }
  }
}

TEST(WildcardNGramFilterTest, one_gram_decides_its_piece) {
  static constexpr std::string_view kValues[]{
    "ab", "abc", "xab", "abx", "bab", "a", "ba", "abxbc", "xabcx", "aab", "b"};
  using Docs = std::vector<irs::doc_id_t>;
  const std::pair<std::string_view, Docs> cases[]{
    {"ab%", {0, 1, 3, 7}},
    {"%ab", {0, 2, 4, 9}},
    {"%abc%", {1, 8}},
    {"a", {5}},
  };
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};
  for (const auto& dir : {tests::kMemoryDirParam, tests::kDirParams[2]}) {
    SCOPED_TRACE(dir.name);
    const WildcardIndex index{kValues, analyzer, dir.factory(nullptr)};
    for (const auto& [pattern, expected] : cases) {
      SCOPED_TRACE(pattern);
      const auto filter = MakeFilter(kTextId, pattern, analyzer, false);
      ASSERT_EQ(nullptr, filter.options().matcher);
      const auto families = index.Run(filter);
      EXPECT_EQ(expected.size(), families.count);
      EXPECT_EQ(expected, families.docs);
      EXPECT_EQ(expected, families.fill);
      EXPECT_EQ(expected, families.probe);
      EXPECT_EQ(expected, Keys(families.hits));
      EXPECT_EQ(expected, Keys(families.fill_scores));
      EXPECT_EQ(expected, Keys(families.probe_scores));
      EXPECT_EQ(expected.size(), families.top_total);
      EXPECT_EQ(expected, index.Docs(filter));
      EXPECT_EQ(expected, Keys(index.ScoresBy(irs::BM25{}, filter)));
    }
  }
}

TEST(WildcardNGramFilterTest, match_stored_terms) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};
  const auto stored = [&](std::span<const std::string_view> values) {
    irs::bstring blob;
    for (const auto v : values) {
      irs::ValueAnalyzer value_analyzer{TestAlloc()};
      irs::ValueTokens tokens{TestAlloc()};
      EXPECT_TRUE(
        value_analyzer.Analyze(analyzer, tests::ToStringT(v), tokens));
      blob += tokens.store();
    }
    return blob;
  };
  const auto like = [&](std::string_view pattern) {
    auto matcher = irs::ByWildcardNGramOptions{TestAccount(), pattern, analyzer,
                                               false, false}
                     .matcher;
    EXPECT_NE(nullptr, matcher) << pattern;
    return matcher;
  };
  const auto regexp = [&](std::string_view pattern) {
    auto matcher = MakeRegexpOptions(pattern, analyzer, false).matcher;
    EXPECT_NE(nullptr, matcher) << pattern;
    return matcher;
  };
  const auto matches = [](const std::shared_ptr<const re2::RE2>& matcher,
                          irs::bytes_view terms) {
    return matcher != nullptr && irs::MatchStoredTerms(*matcher, terms);
  };

  static constexpr std::string_view kOne[]{"foobar"};
  static constexpr std::string_view kThree[]{"abc", "foobar", "xyz"};
  const auto one = stored(kOne);
  const auto three = stored(kThree);

  EXPECT_FALSE(matches(like("fo_bar"), {}));
  EXPECT_TRUE(matches(like("fo_bar"), one));
  EXPECT_FALSE(matches(like("%_az"), one));
  EXPECT_TRUE(matches(like("a_c"), three));
  EXPECT_TRUE(matches(like("fo_bar"), three));
  EXPECT_TRUE(matches(like("x_z"), three));
  EXPECT_FALSE(matches(like("%q_q%"), three));
  EXPECT_FALSE(matches(like("abc_oo%"), three));
  EXPECT_TRUE(matches(regexp("fo+bar"), three));
  EXPECT_TRUE(matches(regexp("[a-c]+"), three));
  EXPECT_FALSE(matches(regexp("f.o"), three));
}

TEST(WildcardNGramFilterOptionsTest, grams_follow_literals) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  const auto opts = MakeRegexpOptions("foo.*bar", analyzer);
  EXPECT_EQ(R"(And("\xfffoo", "bar\xff"))", irs::ToString(opts.query));
  ASSERT_EQ(2U, opts.grams.size());
  EXPECT_EQ(2U, opts.grams.Grams(0).size());
  EXPECT_EQ(2U, opts.grams.Grams(1).size());
  ASSERT_NE(nullptr, opts.matcher);
  EXPECT_TRUE(re2::RE2::FullMatch("foo-bar", *opts.matcher));
  EXPECT_FALSE(re2::RE2::FullMatch("foo", *opts.matcher));

  const auto exact = MakeRegexpOptions("(?s)foo.*", analyzer);
  EXPECT_EQ(R"("\xfffoo")", irs::ToString(exact.query));
  EXPECT_EQ(nullptr, exact.matcher);
  EXPECT_NE(nullptr, MakeRegexpOptions("(?s)foo.*", analyzer, false).matcher);
}

TEST(WildcardNGramFilterOptionsTest, invalid_pattern_matches_nothing) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  for (const std::string_view pattern : {"(", "foo\\", "a{1001}"}) {
    const auto opts = MakeRegexpOptions(pattern, analyzer);
    EXPECT_EQ(irs::GramQuery::Kind::None, opts.query->kind) << pattern;
    EXPECT_EQ(nullptr, opts.matcher) << pattern;
  }
}

TEST(WildcardNGramFilterOptionsTest, regexp_equality_is_by_pattern) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  EXPECT_TRUE(MakeRegexpOptions(".*abc.*x", analyzer) ==
              MakeRegexpOptions(".*abc.*x", analyzer));

  const auto x = MakeRegexpOptions(".*abc.*x", analyzer);
  const auto y = MakeRegexpOptions(".*abc.*y", analyzer);
  EXPECT_EQ(x.query, y.query);
  EXPECT_FALSE(x == y);

  EXPECT_FALSE(
    MakeRegexpOptions("abc", analyzer) ==
    MakeRegexpOptions("abc", analyzer, true, irs::RegexpSyntax::PosixEre));
  EXPECT_FALSE(MakeRegexpOptions("abc", analyzer, true) ==
               MakeRegexpOptions("abc", analyzer, false));
}

TEST(WildcardNGramFilterTest, equal_regexp) {
  irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, 3};

  auto q = MakeRegexpFilter(kFieldId, "foo.*bar", analyzer);
  auto q_same = MakeRegexpFilter(kFieldId, "foo.*bar", analyzer);
  auto q_diff_field = MakeRegexpFilter(kOtherId, "foo.*bar", analyzer);
  auto q_diff_pattern = MakeRegexpFilter(kFieldId, "foo.*baz", analyzer);

  EXPECT_EQ(q, q_same);
  EXPECT_NE(q, q_diff_field);
  EXPECT_NE(q, q_diff_pattern);
}

TEST(WildcardNGramFilterTest, query_matches_re2) {
  static constexpr irs::field_id kField = kTextId;
  static constexpr std::string_view kValues[]{
    "foobar",
    "foobaz",
    "xyz123",
    "hello",
    "world",
    "FOOBAR",
    "abc",
    "xabcx",
    "alpha",
    "ab",
    "ABC",
    "abc\nd",
    "\xD1\x81\xD0\xBE\xD0\xB1\xD0\xB0\xD0\xBA\xD0\xB0",
    "a\x1F"
    "b",
    "",
    "\xE0\x80\x80"
    "abc",
    "kelvin",
    "\xE2\x84\xAA"
    "elvin",
    "KELVIN",
    "\xC5\xBFky",
    "SKY",
    "a\x1F"
    "bcd",
    "\xC3\xBF"
    "bc",
  };
  static constexpr std::string_view kPatterns[]{
    "abc",
    "^abc$",
    "abc.*",
    "(?s)abc.*",
    "(?s).*abc",
    "(?s).*abc.*",
    "(?s)a.*",
    "(?s).*a",
    "(?s).*b.*",
    "(?s).*",
    "(?s)..*",
    "a.*",
    ".*a.*",
    ".*abc",
    ".*abc.*",
    "ab",
    "ab.*",
    ".*a",
    "x.*x",
    "(?i)abc",
    "(?i)foo.*",
    "(?i).*ooba.*",
    "(?i)XABCX",
    "(?i)kelvin",
    "[Kk]elvin",
    "(?i).*elvin",
    "(?i)k.*",
    "(?i)sky",
    "(?i).*ky",
    "(?i)s.*",
    "alpha",
    "foo.*ba[rz]",
    "foo(bar|baz)",
    ".*(abc|xyz).*",
    ".*(abc|x).*",
    "[a-z]+[0-9]+",
    "abc+",
    "a.c",
    "(abc)?",
    "a*",
    ".*",
    "",
    "hel+o",
    "w.r.d",
    "[^x]*",
    "\\bfoo\\w+",
    ".*\xD1\x81\xD0\xBE\xD0\xB1\xD0\xB0\xD0\xBA.*",
    "a\\x1fb",
    "(?s)b.*",
    "(?s).*d",
    "(?s)\\x{ff}.*",
    "(?s).*\\x{ff}bc",
    "[\\s\\S]*abc",
    "\\C*abc",
    "\\C\\C\\Cabc",
    "(",
    "zzz",
  };
  static constexpr irs::doc_id_t kBase = irs::doc_limits::min();

  for (const auto n : {size_t{2}, size_t{3}}) {
    irs::analysis::WildcardTokenizer analyzer{TestAccount(), nullptr, n};
    tests::IndexDir dir{irs::DuckDBEngine::Instance().instance(),
                        TestEnv::MemoryRoot()};
    {
      auto writer = dir.Session(tests::IndexOptions{});
      WildcardField field;
      field.id = kField;
      field.analyzer = &analyzer;

      const auto insert = [&](std::span<const std::string_view> values) {
        auto& ctx = writer;
        for (auto v : values) {
          field.value = v;
          auto doc = ctx.Insert();
          ASSERT_TRUE(tests::InsertField(doc, field));
          auto* cs = doc.Columns();
          ASSERT_NE(nullptr, cs);
          irs::tests::StoreFieldAt(*cs, kStoreId, doc.DocId(), field);
        }
        dir.Commit(writer);
      };
      insert(std::span{kValues}.first(8));
      insert(std::span{kValues}.subspan(8));
    }

    auto reader = dir.Read();
    ASSERT_EQ(2U, reader.size());
    ASSERT_EQ(std::size(kValues), reader.LiveDocs());

    const auto execute = [&](const irs::Filter& q, const irs::Scorer* sort) {
      tests::PreparedFilter prepared{q, reader, sort};
      std::vector<irs::doc_id_t> result;
      irs::doc_id_t offset = 0;
      for (size_t i = 0, size = prepared.size(); i < size; ++i) {
        auto docs = prepared.Execute(i);
        while (!irs::doc_limits::eof(docs->Next())) {
          result.push_back(offset + docs->Value());
        }
        offset += static_cast<irs::doc_id_t>(reader[i].Docs());
      }
      return result;
    };

    const auto check = [&](std::string_view pattern, irs::RegexpSyntax syntax) {
      const re2::RE2 re{pattern,
                        irs::RegexpOptions(syntax, false, TestAccount())};
      for (const bool has_pos : {true, false}) {
        const auto q =
          MakeRegexpFilter(kField, pattern, analyzer, has_pos, syntax);
        std::vector<irs::doc_id_t> expected;
        for (size_t i = 0; i != std::size(kValues); ++i) {
          const auto doc = kBase + static_cast<irs::doc_id_t>(i);
          if (re.ok() && re2::RE2::FullMatch(kValues[i], re)) {
            expected.push_back(doc);
          }
        }
        const auto actual = execute(q, nullptr);
        EXPECT_EQ(expected, actual)
          << "pattern: " << pattern << ", n: " << n << ", pos: " << has_pos
          << ", query: " << irs::ToString(q.options().query);
      }
    };

    for (const auto pattern : kPatterns) {
      check(pattern, irs::RegexpSyntax::Perl);
    }
    for (const std::string_view pattern : {"foo.*", "foo(bar|baz)", "w.r.d"}) {
      check(pattern, irs::RegexpSyntax::PosixEre);
    }

    tests::sort::Boost sort;
    EXPECT_EQ(std::vector<irs::doc_id_t>{kBase},
              execute(MakeRegexpFilter(kField, "foo.*r", analyzer), &sort));

    auto absent = MakeRegexpFilter(kField, "foo.*", analyzer);
    absent.mutable_options()->store_field_id = kOtherId;
    EXPECT_TRUE(execute(absent, nullptr).empty());
  }
}
