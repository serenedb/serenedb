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
#include <absl/cleanup/cleanup.h>
#include <absl/container/flat_hash_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <vector>

#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/search/boolean/exclusion_of.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/plan/profile.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/search/queries/docs_mask.hpp"
#include "iresearch/search/scorers/bm25.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/scorers/indri_dirichlet.hpp"
#include "iresearch/search/scorers/unscored.hpp"
#include "iresearch/search/top/doc_collector.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/scripted_file_system.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::doc_id_t;

inline constexpr irs::field_id kBodyId = 1;
inline constexpr irs::field_id kDelId = 2;
inline constexpr doc_id_t kDocs = 150000;

uint64_t Mix(uint64_t x) noexcept {
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  x *= 0xc4ceb3f99c2b4ad7ULL;
  x ^= x >> 33;
  return x;
}

bool Chance(uint64_t salt, doc_id_t i, uint64_t permille) noexcept {
  return Mix(salt * kDocs + i) % 1000 < permille;
}

uint32_t Freq(uint64_t salt, doc_id_t i) noexcept {
  return 1 + static_cast<uint32_t>(
               std::countr_zero(Mix(~salt * kDocs + i) | (uint64_t{1} << 11)));
}

uint32_t Padding(doc_id_t i) noexcept { return Mix(i * 7919ull + 13) % 48; }

struct Spec {
  std::string_view term;
  uint64_t salt;
  bool (*has)(doc_id_t);
  uint32_t (*freq)(doc_id_t) = nullptr;
};

inline constexpr Spec kSpecs[]{
  {"run", 11, [](doc_id_t i) { return i >= 10000 && i < 30000; }},
  {"half", 12, [](doc_id_t i) { return Chance(1, i, 500); }},
  {"dense", 13, [](doc_id_t i) { return Chance(2, i, 300); }},
  {"mid", 14, [](doc_id_t i) { return Chance(3, i, 50); }},
  {"sparse", 15, [](doc_id_t i) { return Chance(4, i, 10); }},
  {"rare", 16, [](doc_id_t i) { return Chance(5, i, 1); }},
  {"single", 17, [](doc_id_t i) { return i == 77777; }},
  {"holes", 18,
   [](doc_id_t i) { return i >= 50000 && i < 60000 && i % 37 != 0; }},
  {"cluster", 19,
   [](doc_id_t i) {
     return i >= 100000 && i < 110000 ? Chance(6, i, 500) : Chance(6, i, 5);
   }},
  {"edge", 20, [](doc_id_t i) { return i == 5000 || i == 10000; }},
  {"common", 21, [](doc_id_t i) { return Chance(9, i, 900); }},
  {"burst", 22, [](doc_id_t i) { return Chance(10, i, 400); },
   [](doc_id_t i) -> uint32_t { return i >= 2000 && i < 3000 ? 8 : 1; }},
};

irs::TermClause Clause(std::string_view value) {
  return {.field = kBodyId,
          .term = irs::bstring{irs::ViewCast<irs::byte_type>(value)}};
}

bool AlmostEqual(irs::score_t lhs, irs::score_t rhs) {
  return testing::internal::FloatingPoint<irs::score_t>{lhs}.AlmostEquals(
    testing::internal::FloatingPoint<irs::score_t>{rhs});
}

bool HasExpansion(doc_id_t i) noexcept { return Chance(7, i, 300); }

std::string ExpansionTerm(doc_id_t i) {
  return absl::StrCat("pfx", Mix(i * 31ull + 7) % 200);
}

std::string TermsText(doc_id_t i) {
  std::string text = "doc";
  for (const auto& spec : kSpecs) {
    if (spec.has(i)) {
      for (auto n = spec.freq ? spec.freq(i) : Freq(spec.salt, i); n != 0;
           --n) {
        absl::StrAppend(&text, " ", spec.term);
      }
    }
  }
  for (auto n = Padding(i); n != 0; --n) {
    absl::StrAppend(&text, " pad");
  }
  if (HasExpansion(i)) {
    absl::StrAppend(&text, " ", ExpansionTerm(i));
  }
  return text;
}

std::string PhrasesText(doc_id_t i) {
  std::string text = "doc";
  const auto repeat = [&](uint64_t salt, uint64_t permille,
                          std::string_view words) {
    if (Chance(salt, i, permille)) {
      for (auto n = Freq(salt, i); n != 0; --n) {
        absl::StrAppend(&text, " ", words);
      }
    }
  };
  repeat(39, 30, "club");
  repeat(31, 2, "harbor town");
  repeat(32, 600, "town");
  repeat(33, 5, "medal of honor");
  repeat(34, 10, "medal");
  repeat(35, 20, "honor");
  repeat(36, 700, "of");
  repeat(40, 10, "brass brass brass");
  repeat(41, 2, "brass band");
  repeat(42, 500, "band");
  repeat(43, 1, "zephyr alpha beta");
  repeat(44, 8, "zephyr");
  repeat(45, 200, "alpha");
  repeat(46, 200, "beta");
  repeat(47, 10, "omega alpha");
  if (Chance(37, i, 3)) {
    absl::StrAppend(&text, " visit port", Mix(i * 13ull + 5) % 40);
  }
  if (Chance(38, i, 500)) {
    absl::StrAppend(&text, " port", Mix(i * 17ull + 3) % 40);
  }
  for (auto n = Padding(i); n != 0; --n) {
    absl::StrAppend(&text, " pad");
  }
  return text;
}

inline constexpr doc_id_t kHintDocs = 1440000;
inline constexpr doc_id_t kFarTops = 1080000;

uint32_t HintTimes(doc_id_t i) noexcept {
  if (i < 16) {
    return 28;
  }
  if (i >= kFarTops && i < kFarTops + 32000 && i % 1000 == 0) {
    return 29 + (i - kFarTops) / 1000;
  }
  return Chance(12, i, 250) ? 1 : 0;
}

std::string HintText(doc_id_t i) {
  std::string text = "doc";
  for (uint32_t n = 0, times = HintTimes(i); n != times; ++n) {
    absl::StrAppend(&text,
                    " kilo lima mike november oscar papa quebec romeo sierra"
                    " tango whiskey uniform xray victor yankee",
                    Mix(i * 7ull + n) % 9);
  }
  return text;
}

enum class Deletes : uint8_t {
  None,
  Arrays,
  Bitsets,
  Runs,
  Mixed,
  Array,
  Bitset,
  Run,
};

irs::MaskKind KindOf(Deletes deletes) noexcept {
  switch (deletes) {
    case Deletes::Arrays:
      return irs::MaskKind::Arrays;
    case Deletes::Bitsets:
      return irs::MaskKind::Bitsets;
    case Deletes::Runs:
    case Deletes::None:
      return irs::MaskKind::Runs;
    case Deletes::Mixed:
      return irs::MaskKind::Mixed;
    case Deletes::Array:
      return irs::MaskKind::Array;
    case Deletes::Bitset:
      return irs::MaskKind::Bitset;
    case Deletes::Run:
      return irs::MaskKind::Run;
  }
  return irs::MaskKind::Mixed;
}

bool Deleted(Deletes deletes, doc_id_t i) noexcept {
  const doc_id_t doc = i;
  const auto chunk = doc >> 16;
  const auto low = doc & 0xFFFF;
  const bool array = low % 4999 == 0;
  const bool bitset = low % 3 == 0;
  const bool run = low >= 1000 && low < 3000;
  switch (deletes) {
    case Deletes::None:
      return false;
    case Deletes::Arrays:
      return array;
    case Deletes::Bitsets:
      return bitset;
    case Deletes::Runs:
      return run;
    case Deletes::Mixed:
      return chunk == 0 ? bitset : chunk == 1 ? array : run;
    case Deletes::Array:
      return chunk == 0 && array;
    case Deletes::Bitset:
      return chunk == 0 && bitset;
    case Deletes::Run:
      return chunk == 0 && run;
  }
  return false;
}

class AlternateRuns final : public irs::detail::TableFilter {
 public:
  static constexpr doc_id_t kRun = 1000;

  static bool Keeps(doc_id_t doc) noexcept { return doc / kRun % 2 == 0; }

  doc_id_t Live(doc_id_t doc) final {
    if (Keeps(doc)) {
      return doc;
    }
    const auto next = (int64_t{doc} / kRun + 1) * kRun;
    return next < irs::doc_limits::kEOF ? static_cast<doc_id_t>(next)
                                        : irs::doc_limits::kEOF;
  }

  bool Foldable() const noexcept final { return true; }

  double Share() const final { return 0.5; }

  uint64_t CountAndClear(doc_id_t base, uint64_t* mask, uint32_t words) final {
    const uint64_t kept = Narrow(base, mask, mask, nullptr, words);
    std::memset(mask, 0, words * sizeof(uint64_t));
    return kept;
  }

  uint32_t Narrow(doc_id_t* docs, irs::score_t* scores, uint32_t n) final {
    uint32_t kept = 0;
    for (uint32_t i = 0; i != n; ++i) {
      if (!Keeps(docs[i])) {
        continue;
      }
      docs[kept] = docs[i];
      if (scores != nullptr) {
        scores[kept] = scores[i];
      }
      ++kept;
    }
    return kept;
  }

  uint32_t Narrow(doc_id_t base, const uint64_t* in, uint64_t* out,
                  irs::score_t* /*scores*/, uint32_t words) final {
    uint32_t kept = 0;
    for (uint32_t w = 0; w != words; ++w) {
      auto word = in[w];
      for (auto bits = in[w]; bits != 0; bits &= bits - 1) {
        const auto bit = static_cast<uint32_t>(std::countr_zero(bits));
        if (Keeps(base + w * 64 + bit)) {
          ++kept;
        } else {
          word &= ~(uint64_t{1} << bit);
        }
      }
      out[w] = word;
    }
    return kept;
  }
};

bool HasPhrase(std::string_view text, std::span<const std::string_view> parts) {
  const std::vector<std::string_view> tokens = absl::StrSplit(text, ' ');
  return std::search(tokens.begin(), tokens.end(), parts.begin(),
                     parts.end()) != tokens.end();
}

struct Shape {
  std::vector<std::string_view> must;
  std::vector<std::string_view> must_not;
  std::vector<std::vector<std::string_view>> any;
  std::vector<std::string_view> should;
  std::vector<std::string_view> must_not_prefixes;
  std::vector<std::string_view> should_prefixes;
  std::vector<std::vector<std::string_view>> must_not_phrases;
};

irs::Filter::ptr PrefixOf(std::string_view prefix) {
  auto filter = std::make_unique<irs::ByPrefix>();
  *filter->mutable_field_id() = kBodyId;
  filter->mutable_options()->term =
    irs::bstring{irs::ViewCast<irs::byte_type>(prefix)};
  return filter;
}

irs::Filter::ptr PhraseOf(std::span<const std::string_view> parts,
                          irs::PosAttr::value_t offs_max = 1) {
  auto filter = std::make_unique<irs::ByPhrase>();
  *filter->mutable_field_id() = kBodyId;
  auto& options = *filter->mutable_options();
  for (const auto part : parts) {
    if (part.ends_with('*')) {
      options.push_back<irs::ByPrefixOptions>(1, offs_max).term = irs::bstring{
        irs::ViewCast<irs::byte_type>(part.substr(0, part.size() - 1))};
    } else {
      options.push_back<irs::ByTermOptions>(1, offs_max).term =
        irs::bstring{irs::ViewCast<irs::byte_type>(part)};
    }
  }
  return filter;
}

irs::Filter::ptr GappedPhraseOf(std::string_view first,
                                std::string_view second) {
  auto filter = std::make_unique<irs::ByPhrase>();
  *filter->mutable_field_id() = kBodyId;
  auto& options = *filter->mutable_options();
  options.push_back<irs::ByTermOptions>().term =
    irs::bstring{irs::ViewCast<irs::byte_type>(first)};
  if (second.ends_with('*')) {
    options.push_back<irs::ByPrefixOptions>(1, 3).term = irs::bstring{
      irs::ViewCast<irs::byte_type>(second.substr(0, second.size() - 1))};
  } else {
    options.push_back<irs::ByTermOptions>(1, 3).term =
      irs::bstring{irs::ViewCast<irs::byte_type>(second)};
  }
  return filter;
}

irs::Filter::ptr GappedOf(std::span<const std::string_view> parts) {
  auto filter = std::make_unique<irs::ByPhrase>();
  *filter->mutable_field_id() = kBodyId;
  auto& options = *filter->mutable_options();
  options.push_back<irs::ByTermOptions>().term =
    irs::bstring{irs::ViewCast<irs::byte_type>(parts.front())};
  for (const auto part : parts.subspan(1)) {
    options.push_back<irs::ByTermOptions>(1, 3).term =
      irs::bstring{irs::ViewCast<irs::byte_type>(part)};
  }
  return filter;
}

class PrunedTopTest : public tests::IndexTestBase {
 protected:
  void Build(std::string (*text)(doc_id_t) = TermsText,
             Deletes deletes = Deletes::None, doc_id_t docs = kDocs) {
    _docs = docs;
    tests::IndexOptions options;
    options.scorer = _ranking;
    auto writer = open_writer(tests::kOmCreate, std::move(options));
    auto body = std::make_shared<tests::TextField<std::string>>(
      "body", false, irs::IndexFeatures::Norm);
    body->id = kBodyId;
    auto del = std::make_shared<tests::TextField<std::string>>(
      "del", false, irs::IndexFeatures::None);
    del->id = kDelId;
    del->value("x");
    tests::Document doc;
    doc.insert(body, true, false);
    tests::Document deleted;
    deleted.insert(body, true, false);
    deleted.insert(del, true, false);
    for (doc_id_t i = 0; i != _docs; ++i) {
      body->value(text(i));
      ASSERT_TRUE(Insert(writer, Deleted(deletes, i) ? deleted : doc));
    }
    dir().Commit(writer);
    if (deletes != Deletes::None) {
      tests::Remove(dir(), {.field = kDelId, .values = {"x"}});
    }
    _reader = dir().Read();
    ASSERT_EQ(1, _reader.size());
    if (deletes != Deletes::None) {
      const auto* mask = _reader[0].Deleted();
      ASSERT_NE(nullptr, mask);
      ASSERT_EQ(magic_enum::enum_name(KindOf(deletes)),
                magic_enum::enum_name(mask->Kind()));
    }
  }

  std::vector<irs::QueryBuilder::ptr> Prepare(const irs::Filter& filter) {
    irs::PreparedCollector collector{filter, *_ranking, _stats, 1};
    std::vector<irs::QueryBuilder::ptr> queries;
    for (const auto& segment : _reader) {
      queries.emplace_back(irs::PrepareMasked(
        filter, segment, {.collector = collector.Get(), .profile = _profile}));
    }
    collector.Finish();
    return queries;
  }

  absl::flat_hash_map<doc_id_t, irs::score_t> Matches(
    const irs::Filter& filter) {
    absl::flat_hash_map<doc_id_t, irs::score_t> out;
    const auto queries = Prepare(filter);
    if (!queries[0] || irs::QueryBuilder::IsEmpty(*queries[0])) {
      return out;
    }
    if (_cold) {
      DropCaches();
    }
    irs::ColumnArgsFetcher fetcher;
    auto plan =
      queries[0]->PlanScored({.scorer = *_ranking, .fetcher = fetcher});
    constexpr uint32_t kBatch = irs::doc_limits::kMinCapacity;
    irs::SlackBuf<doc_id_t, kBatch, irs::doc_limits::kDocsSlack> docs;
    irs::SlackBuf<irs::score_t, kBatch, irs::doc_limits::kScoresSlack> scores;
    const auto end = _docs;
    for (auto min = irs::doc_limits::kMin; min < end; min += kBatch) {
      const auto n = plan->Run(min, std::min<doc_id_t>(min + kBatch, end),
                               docs.data(), scores.data());
      for (uint32_t j = 0; j != n; ++j) {
        if (_table && !AlternateRuns::Keeps(docs.data()[j])) {
          continue;
        }
        out.emplace(docs.data()[j], scores.data()[j]);
      }
    }
    return out;
  }

  void DropCaches() {
    tests::DropScriptedMappings();
    if (_cold_store) {
      auto& cache = irs::Runtime::Get().FileCache();
      cache.SetEnabled(false);
      cache.SetEnabled(true);
    }
    duckdb::PageResidency::Invalidate();
  }

  static constexpr doc_id_t kGapSpan = 9973;

  static bool InKeptSpan(doc_id_t doc) noexcept {
    return doc / kGapSpan % 2 == 0;
  }

  void CheckGapped(const irs::Filter& filter,
                   const absl::flat_hash_map<doc_id_t, irs::score_t>& matches) {
    uint64_t expected = 0;
    for (const auto& [doc, score] : matches) {
      expected += InKeptSpan(doc) ? 1 : 0;
    }
    const auto queries = Prepare(filter);
    if (!queries[0] || irs::QueryBuilder::IsEmpty(*queries[0])) {
      ASSERT_EQ(0, expected);
      return;
    }
    const auto end = _docs;
    const auto kept_end = [&](doc_id_t from) {
      return from + std::min(kGapSpan, end - from);
    };
    DropCaches();
    auto count = queries[0]->PlanCount(
      {.table = _table, .span = kGapSpan, .partial = true});
    ASSERT_NE(nullptr, count);
    uint64_t counted = 0;
    for (auto from = irs::doc_limits::kMin; from < end; from += 2 * kGapSpan) {
      counted += count->Run(from, kept_end(from));
    }
    counted += count->Finish();
    ASSERT_EQ(expected, counted);
    DropCaches();
    irs::ColumnArgsFetcher fetcher;
    auto plan =
      queries[0]->PlanScored({.scorer = *_ranking, .fetcher = fetcher});
    constexpr uint32_t kBatch = irs::doc_limits::kMinCapacity;
    irs::SlackBuf<doc_id_t, kBatch, irs::doc_limits::kDocsSlack> docs;
    irs::SlackBuf<irs::score_t, kBatch, irs::doc_limits::kScoresSlack> scores;
    uint64_t scored = 0;
    for (auto from = irs::doc_limits::kMin; from < end; from += 2 * kGapSpan) {
      const auto to = kept_end(from);
      for (auto at = from; at < to; at += kBatch) {
        const auto n = plan->Run(at, std::min<doc_id_t>(at + kBatch, to),
                                 docs.data(), scores.data());
        for (uint32_t j = 0; j != n; ++j) {
          const auto doc = docs.data()[j];
          if (_table && !AlternateRuns::Keeps(doc)) {
            continue;
          }
          const auto it = matches.find(doc);
          ASSERT_NE(it, matches.end()) << doc;
          ASSERT_TRUE(AlmostEqual(it->second, scores.data()[j])) << doc;
          ++scored;
        }
      }
    }
    ASSERT_EQ(expected, scored);
  }

  std::vector<irs::ScoreDoc> Top(const irs::Filter& filter, size_t k,
                                 doc_id_t span, bool prune, bool bounds,
                                 bool reuse, bool seeding, uint64_t& total) {
    const auto queries = Prepare(filter);
    DropCaches();
    std::vector<irs::ScoreDoc> hits(k);
    std::atomic<irs::score_t> threshold{
      std::numeric_limits<irs::score_t>::lowest()};
    irs::LoserScoreCollector collector{threshold, hits};
    collector.SetSegment(0);
    if (queries[0] && !irs::QueryBuilder::IsEmpty(*queries[0])) {
      const auto end = _docs;
      const auto plan_top = [&](irs::ColumnArgsFetcher& fetcher) {
        return queries[0]->PlanTop({.scorer = *_ranking,
                                    .fetcher = fetcher,
                                    .table = _table,
                                    .prune = prune,
                                    .bounds = bounds,
                                    .seeding = seeding,
                                    .k = static_cast<uint32_t>(k)});
      };
      irs::ColumnArgsFetcher shared;
      auto reused = reuse ? plan_top(shared) : nullptr;
      for (auto from = irs::doc_limits::kMin; from < end; from += span) {
        irs::ColumnArgsFetcher fetcher;
        auto own = reuse ? nullptr : plan_top(fetcher);
        auto* const plan = reuse ? reused.get() : own.get();
        if (!plan) {
          break;
        }
        const doc_id_t to = from + std::min(span, end - from);
        plan->Run(from, to, collector);
      }
    }
    collector.SortHits();
    total = collector.TotalMatches();
    hits.resize(std::min(k, collector.AcceptedCount()));
    return hits;
  }

  void Check(const Shape& shape) {
    SCOPED_TRACE(
      absl::StrCat("+", absl::StrJoin(shape.must, " +"), " -",
                   absl::StrJoin(shape.must_not, " -"), " any ",
                   shape.any.size(), " ", absl::StrJoin(shape.should, " "),
                   " -", absl::StrJoin(shape.must_not_prefixes, "* -"), "* ",
                   absl::StrJoin(shape.should_prefixes, "* ")));
    irs::BooleanFilter filter;
    for (const auto term : shape.must) {
      filter.Add(Clause(term), irs::Occur::Must);
    }
    for (const auto term : shape.must_not) {
      filter.Add(Clause(term), irs::Occur::MustNot);
    }
    for (const auto prefix : shape.must_not_prefixes) {
      filter.Add(PrefixOf(prefix), irs::Occur::MustNot);
    }
    for (const auto term : shape.should) {
      filter.Add(Clause(term), irs::Occur::Should);
    }
    for (const auto prefix : shape.should_prefixes) {
      filter.Add(PrefixOf(prefix), irs::Occur::Should);
    }
    if (shape.must.empty() && shape.any.empty()) {
      filter.SetMinShouldMatch(1);
    }
    for (const auto& terms : shape.any) {
      auto group = std::make_unique<irs::BooleanFilter>();
      for (const auto term : terms) {
        group->Add(Clause(term), irs::Occur::Should);
      }
      group->SetMinShouldMatch(1);
      filter.Add(std::move(group), irs::Occur::Must);
    }
    CheckRanking(filter);
  }

  struct Mixed {
    std::vector<std::vector<std::string_view>> phrases;
    std::vector<std::string_view> terms;
    std::vector<std::string_view> excluded;
    irs::PosAttr::value_t offs_max = 1;
  };

  void CheckMixed(const Mixed& shape, irs::Occur occur) {
    irs::BooleanFilter filter;
    std::vector<std::string> trace;
    for (const auto& parts : shape.phrases) {
      filter.Add(PhraseOf(parts, shape.offs_max), occur);
      trace.push_back(absl::StrCat("\"", absl::StrJoin(parts, " "), "\""));
    }
    for (const auto term : shape.terms) {
      filter.Add(Clause(term), occur);
      trace.emplace_back(term);
    }
    for (const auto term : shape.excluded) {
      filter.Add(Clause(term), irs::Occur::MustNot);
      trace.push_back(absl::StrCat("-", term));
    }
    if (occur == irs::Occur::Should) {
      filter.SetMinShouldMatch(1);
    }
    SCOPED_TRACE(absl::StrJoin(trace, " "));
    CheckRanking(filter);
  }

  using Run = std::tuple<doc_id_t, bool, bool, bool>;
  static constexpr size_t kRankingK[]{1, 10, 100, 1000};
  static constexpr Run kRankingRuns[]{
    {kDocs, true, true, false},  {9973, true, true, false},
    {9973, true, true, true},    {kDocs, true, false, false},
    {9973, true, false, true},   {kDocs, false, false, false},
    {9973, false, false, false},
  };
  static constexpr size_t kHintK[]{1, 10};
  static constexpr Run kHintRuns[]{
    {kDocs, true, true, false}, {9973, true, true, false},
    {9973, true, true, true},   {kDocs, true, false, false},
    {9973, true, false, true},
  };
  static constexpr Run kHintPhraseRuns[]{
    {kHintDocs, true, true, false},
    {9973, true, true, true},
  };

  static std::vector<std::tuple<doc_id_t, bool, bool, bool, bool>> WithSeeding(
    std::span<const Run> runs) {
    std::vector<std::tuple<doc_id_t, bool, bool, bool, bool>> all;
    for (const auto [span, prune, bounds, reuse] : runs) {
      all.emplace_back(span, prune, bounds, reuse, false);
      if (prune && bounds && !reuse && span >= kDocs) {
        all.emplace_back(span, prune, bounds, reuse, true);
      }
    }
    return all;
  }

  void CheckRanking(const irs::Filter& filter,
                    std::span<const size_t> ks = kRankingK,
                    std::span<const Run> runs = kRankingRuns) {
    const auto matches = Matches(filter);
    if (_cold) {
      CheckGapped(filter, matches);
    }
    std::vector<irs::score_t> ranked;
    ranked.reserve(matches.size());
    for (const auto& [doc, score] : matches) {
      ranked.push_back(score);
    }
    absl::c_sort(ranked, std::greater<>{});
    for (const size_t k : ks) {
      for (const auto [span, prune, bounds, reuse, seeding] :
           WithSeeding(runs)) {
        SCOPED_TRACE(absl::StrCat("k ", k, " span ", span, " prune ", prune,
                                  " bounds ", bounds, " reuse ", reuse,
                                  " seeding ", seeding));
        uint64_t total = 0;
        const auto hits =
          Top(filter, k, span, prune, bounds, reuse, seeding, total);
        if (!prune) {
          ASSERT_EQ(matches.size(), total);
        }
        ASSERT_EQ(std::min(k, matches.size()), hits.size());
        if (hits.empty()) {
          continue;
        }
        const auto kth = ranked[hits.size() - 1];
        absl::flat_hash_map<doc_id_t, irs::score_t> seen;
        for (size_t i = 0; i != hits.size(); ++i) {
          const auto it = matches.find(hits[i].doc);
          ASSERT_NE(it, matches.end()) << hits[i].doc;
          ASSERT_TRUE(AlmostEqual(it->second, hits[i].score))
            << hits[i].doc << " " << it->second << " " << hits[i].score;
          ASSERT_TRUE(i == 0 || hits[i - 1].score >= hits[i].score) << i;
          seen.emplace(hits[i].doc, hits[i].score);
        }
        ASSERT_TRUE(AlmostEqual(kth, hits.back().score))
          << kth << " " << hits.back().score;
        for (const auto& [doc, score] : matches) {
          if (score > kth && !AlmostEqual(score, kth)) {
            ASSERT_TRUE(seen.contains(doc)) << doc << " " << score;
          }
        }
      }
    }
  }

  bool HintsRun() const {
    const auto name = std::get<0>(GetParam()).name;
    return name == "scripted" || name == "sim";
  }

  template<typename F>
  void InColdStore(F&& check) {
    _cold = true;
    std::optional<tests::ScopedSetting> largest;
    std::optional<tests::ScopedSetting> smallest;
    if (std::get<0>(GetParam()).name == "sim") {
      largest.emplace("external_file_cache_remote_max_block_size",
                      duckdb::Value::UBIGINT(65536));
      smallest.emplace("external_file_cache_remote_min_block_size",
                       duckdb::Value::UBIGINT(32768));
      _cold_store = true;
    }
    absl::Cleanup restore = [&] {
      _cold = false;
      _cold_store = false;
      _table = nullptr;
      _ranking = &_scorer;
    };
    check();
  }

  void CheckHints(Deletes deletes) {
    InColdStore([&] {
      AlternateRuns runs;
      Build(TermsText, deletes);
      for (auto* table : {static_cast<AlternateRuns*>(nullptr), &runs}) {
        SCOPED_TRACE(table ? "table filter" : "no table filter");
        _table = table;
        for (const auto& shape : std::vector<Shape>{
               {{"common"}, {}},
               {{"rare"}, {"half"}},
               {{"sparse"}, {"dense", "mid"}},
               {{"mid"}, {"half", "single"}},
               {{"cluster"}, {"half", "run"}},
               {{"sparse"}, {"holes", "cluster"}},
               {{"half"}, {"sparse", "rare"}},
               {{"common"}, {"rare"}},
               {{"burst"}, {"edge"}},
               {{"common"}, {"single", "edge"}},
               {.must = {"half"}, .must_not_prefixes = {"pfx1"}},
               {.must = {"common"}, .must_not_prefixes = {"pfx"}},
               {.must = {"rare"}, .must_not_prefixes = {"pfx"}},
               {.must = {"common"}, .must_not_phrases = {{"half", "dense"}}},
               {.must = {"common"},
                .must_not_phrases = {{"half", "dense"}, {"mid", "sparse"}}},
               {.must = {"half"},
                .must_not = {"rare"},
                .must_not_phrases = {{"dense", "mid"}}},
               {.must = {"mid"},
                .must_not_phrases = {{"sparse", "holes", "cluster"}}},
               {.must = {"holes"},
                .must_not_phrases = {{"mid", "sparse", "cluster"}}},
               {.must = {"mid"},
                .must_not_phrases = {{"run", "half", "sparse", "holes"}}},
             }) {
          CheckHinted(shape);
        }
      }
    });
  }

  void CheckPhraseShapes(std::span<const size_t> ks,
                         std::span<const Run> runs) {
    AlternateRuns alternate;
    absl::Cleanup restore = [&] { _table = nullptr; };
    for (auto* table : {static_cast<AlternateRuns*>(nullptr), &alternate}) {
      SCOPED_TRACE(table ? "table filter" : "no table filter");
      _table = table;
      for (const auto& parts : std::vector<std::vector<std::string_view>>{
             {"kilo", "lima"},
             {"mike", "november", "oscar"},
             {"papa", "quebec", "romeo", "sierra"},
             {"victor", "yankee*"},
           }) {
        SCOPED_TRACE(absl::StrJoin(parts, " "));
        CheckRanking(*PhraseOf(parts), ks, runs);
      }
      for (const auto& parts : std::vector<std::vector<std::string_view>>{
             {"tango", "uniform"},
             {"tango", "uniform", "xray"},
             {"tango", "uniform", "xray", "victor"},
           }) {
        SCOPED_TRACE(absl::StrCat("gapped ", absl::StrJoin(parts, " ")));
        CheckRanking(*GappedOf(parts), ks, runs);
      }
      {
        SCOPED_TRACE("gapped xray yankee*");
        CheckRanking(*GappedPhraseOf("xray", "yankee*"), ks, runs);
      }
      SCOPED_TRACE("victor (yankee1 | yankee2)");
      irs::ByPhrase alternatives;
      *alternatives.mutable_field_id() = kBodyId;
      alternatives.mutable_options()->push_back<irs::ByTermOptions>().term =
        irs::bstring{irs::ViewCast<irs::byte_type>(std::string_view{"victor"})};
      auto& set =
        alternatives.mutable_options()->push_back<irs::TermSetOptions>().terms;
      for (const std::string_view term : {"yankee1", "yankee2"}) {
        set.emplace(irs::ViewCast<irs::byte_type>(term));
      }
      CheckRanking(alternatives, ks, runs);
    }
  }

  void CheckHintedPhrases() {
    const irs::BM25 bm15{irs::BM25::K(), 0.f};
    InColdStore([&] {
      _ranking = &bm15;
      Build(HintText, Deletes::None, kHintDocs);
      CheckPhraseShapes(kHintK, kHintPhraseRuns);
    });
  }

  void CheckHinted(const Shape& shape) {
    irs::BooleanFilter filter;
    for (const auto term : shape.must) {
      filter.Add(Clause(term), irs::Occur::Must);
    }
    for (const auto term : shape.must_not) {
      filter.Add(Clause(term), irs::Occur::MustNot);
    }
    for (const auto prefix : shape.must_not_prefixes) {
      filter.Add(PrefixOf(prefix), irs::Occur::MustNot);
    }
    std::vector<std::string> phrases;
    for (const auto& parts : shape.must_not_phrases) {
      filter.Add(PhraseOf(parts), irs::Occur::MustNot);
      phrases.push_back(absl::StrCat("-\"", absl::StrJoin(parts, " "), "\""));
    }
    SCOPED_TRACE(absl::StrCat("+", absl::StrJoin(shape.must, " +"), " -",
                              absl::StrJoin(shape.must_not, " -"), " -",
                              absl::StrJoin(shape.must_not_prefixes, "* -"),
                              " ", absl::StrJoin(phrases, " ")));
    CheckRanking(filter, kRankingK, kHintRuns);
  }

  irs::BM25 _scorer;
  const irs::Scorer* _ranking = &_scorer;
  irs::StatsArena _stats{duckdb::Allocator::DefaultAllocator()};
  tests::Reader _reader;
  irs::QueryProfile* _profile = nullptr;
  AlternateRuns* _table = nullptr;
  bool _cold = false;
  bool _cold_store = false;
  doc_id_t _docs = kDocs;
};

TEST_P(PrunedTopTest, conjunctions_across_block_kinds) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"mid", "dense"}, {}},
         {{"sparse", "half"}, {}},
         {{"rare", "dense"}, {}},
         {{"dense", "half"}, {}},
         {{"run", "mid"}, {}},
         {{"run", "half"}, {}},
         {{"holes", "sparse"}, {}},
         {{"holes", "dense"}, {}},
         {{"single", "half"}, {}},
         {{"rare", "sparse"}, {}},
         {{"cluster", "half"}, {}},
         {{"mid", "dense", "half"}, {}},
         {{"sparse", "mid", "dense", "half"}, {}},
         {{"rare", "mid", "run"}, {}},
         {{"cluster", "mid", "dense"}, {}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, leads_skip_runs_of_non_competitive_blocks) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"burst", "common"}, {}},
         {{"burst", "dense"}, {}},
         {{"mid", "burst", "common"}, {}},
         {{"burst", "common"}, {"rare"}},
         {.must = {"burst"}, .should = {"common"}},
         {.must = {"burst"}, .should = {"common", "mid"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, conjunctions_with_exclusions) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"mid", "half"}, {"sparse"}},
         {{"sparse", "dense"}, {"run", "holes"}},
         {{"cluster", "dense"}, {"half"}},
         {{"mid", "dense", "half"}, {"rare", "cluster"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, windowed_conjunctions_join_windows_narrowed_to_a_block) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"mid", "holes"}, {}},
         {{"cluster", "mid", "holes"}, {}},
         {{"cluster", "mid", "dense"}, {"sparse"}},
         {{"mid", "holes", "half"}, {"rare", "run"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest,
       single_terms_score_frequencies_that_can_beat_the_threshold) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"half"}, {}},
         {{"dense"}, {}},
         {{"mid"}, {}},
         {{"sparse"}, {}},
         {{"common"}, {}},
         {{"burst"}, {}},
         {{"cluster"}, {}},
         {{"run"}, {}},
         {{"holes"}, {}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, single_terms_with_exclusions) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"rare"}, {"half"}},
         {{"sparse"}, {"dense", "mid"}},
         {{"mid"}, {"half", "single"}},
         {{"cluster"}, {"half", "run"}},
         {{"sparse"}, {"holes", "cluster"}},
         {{"half"}, {"sparse", "rare"}},
         {{"common"}, {"rare"}},
         {{"burst"}, {"edge"}},
         {{"common"}, {"single", "edge"}},
       }) {
    Check(shape);
  }
  std::vector<std::string> words;
  for (size_t i = 0; i != 20; ++i) {
    words.push_back(absl::StrCat("pfx", i));
  }
  for (const std::string_view lead : {"rare", "sparse"}) {
    Check({{lead}, {words.begin(), words.end()}});
  }
}

TEST(PrunedExcludeCosts, sparse_term_under_a_dense_lead_is_probed) {
  constexpr irs::doc_id_t kSegmentDocs = 5032104;
  constexpr uint64_t kLeadDocs = 4168066;
  constexpr uint64_t kCandidates = 9335;
  irs::PostingMeta excluded;
  excluded.docs_count = 2751;
  const irs::detail::PostingClause clause{irs::TermState{nullptr, excluded}};
  const irs::detail::ExcludeCosts costs{
    std::span{&clause, 1}, {},
    kCandidates,           kLeadDocs,
    kSegmentDocs,          irs::detail::ExcludeUse::PerBlock};
  EXPECT_EQ(costs.Probed(), irs::detail::ExcludeForm::Probes);
}

TEST(PrunedExcludeCosts, every_term_of_the_same_length_counts) {
  irs::PostingMeta excluded;
  excluded.docs_count = 2751;
  const auto probed = [&](size_t terms) {
    const std::vector<irs::detail::PostingClause> clauses(
      terms, irs::detail::PostingClause{irs::TermState{nullptr, excluded}});
    return irs::detail::ExcludeCosts{std::span{clauses},
                                     {},
                                     9335,
                                     4168066,
                                     5032104,
                                     irs::detail::ExcludeUse::PerBlock}
      .Probed();
  };
  EXPECT_EQ(probed(1), irs::detail::ExcludeForm::Probes);
  EXPECT_EQ(probed(10), irs::detail::ExcludeForm::Bitset);
}

TEST(PrunedExcludeCosts,
     dense_exclusion_folds_only_a_segment_the_plan_reaches) {
  constexpr irs::doc_id_t kSegmentDocs = 7142871;
  constexpr irs::doc_id_t kUnitDocs = 122880;
  constexpr uint64_t kCandidates = 170000;
  irs::PostingMeta excluded;
  excluded.docs_count = 7000000;
  const irs::detail::PostingClause clause{irs::TermState{nullptr, excluded}};
  const auto costs = [&] {
    return irs::detail::ExcludeCosts{
      std::span{&clause, 1}, {},           kCandidates,
      kCandidates,           kSegmentDocs, irs::detail::ExcludeUse::PerDoc};
  };
  EXPECT_EQ(costs().Windowed(), irs::detail::ExcludeForm::Bitset);
  const irs::detail::FoldReachScope unit{kUnitDocs};
  EXPECT_NE(costs().Windowed(), irs::detail::ExcludeForm::Bitset);
  EXPECT_NE(costs().Probed(), irs::detail::ExcludeForm::Bitset);
}

TEST(PrunedExcludeCosts, every_form_needs_a_plan_of_each_condition) {
  using irs::detail::ExcludeForm;
  constexpr auto kUse = irs::detail::ExcludeUse::PerDoc;
  constexpr irs::doc_id_t kSegmentDocs = 65536;
  constexpr irs::doc_id_t kUnitDocs = 2048;
  const tests::EmptySegment segment{kSegmentDocs};
  std::vector<irs::QueryBuilder::ptr> filters;
  filters.push_back(irs::QueryBuilder::Empty());
  const auto check = [&](uint64_t candidates, irs::doc_id_t span,
                         ExcludeForm form) {
    const irs::detail::FoldReachScope reach{span};
    const irs::detail::ExcludeCosts costs{
      {}, filters, candidates, kSegmentDocs, kSegmentDocs, kUse};
    EXPECT_EQ(form, costs.Probed());
    EXPECT_FALSE(irs::detail::PlanExclusion(kUse, {}, filters, segment,
                                            candidates, kSegmentDocs));
  };
  check(1, 0, ExcludeForm::Probes);
  check(kSegmentDocs, 0, ExcludeForm::Bitset);
  check(kSegmentDocs, kUnitDocs, ExcludeForm::Window);
}

TEST(PrunedExcludeCosts, a_shared_bitset_beats_what_each_plan_would_read) {
  using irs::detail::ExcludeForm;
  constexpr irs::doc_id_t kSegmentDocs = 40000000;
  constexpr irs::doc_id_t kUnitDocs = 122880;
  const auto probed = [&](size_t terms, uint32_t docs, uint64_t candidates,
                          const irs::detail::FoldReach& reach) {
    irs::PostingMeta excluded;
    excluded.docs_count = docs;
    excluded.first = 1;
    excluded.last = kSegmentDocs;
    const std::vector<irs::detail::PostingClause> clauses(
      terms, irs::detail::PostingClause{irs::TermState{nullptr, excluded}});
    const irs::detail::FoldReachScope scope{reach};
    return irs::detail::ExcludeCosts{
      std::span{clauses}, {},           candidates,
      candidates,         kSegmentDocs, irs::detail::ExcludeUse::PerBlock}
      .Probed();
  };
  irs::detail::SegmentFolds folds{1.0 / 8};
  const irs::detail::FoldReach unit{kUnitDocs, &folds};
  EXPECT_EQ(probed(65, 16923, 4000000, 0), ExcludeForm::Bitset);
  EXPECT_NE(probed(65, 16923, 4000000, unit), ExcludeForm::Bitset);
  EXPECT_EQ(probed(5000, 200, 4000000, unit), ExcludeForm::Bitset);
  EXPECT_NE(probed(65, 16923, 40000, unit), ExcludeForm::Bitset);
  EXPECT_EQ(probed(100000, 11, 4000000, 0), ExcludeForm::Bitset);
  EXPECT_EQ(probed(100000, 11, 4000000, unit), ExcludeForm::Bitset);
}

TEST(PrunedExcludeCosts, a_partial_plan_replaces_only_a_bitset) {
  using irs::detail::ExcludeForm;
  using irs::detail::ExcludeUse;
  constexpr irs::doc_id_t kUnitDocs = 122880;
  size_t replaced = 0;
  size_t kept = 0;
  size_t taken = 0;
  const auto check = [&](ExcludeForm whole, ExcludeForm unit) {
    EXPECT_NE(unit, ExcludeForm::Bitset);
    if (whole == ExcludeForm::Bitset) {
      ++replaced;
    } else {
      EXPECT_EQ(unit, whole);
      ++kept;
    }
  };
  for (const irs::doc_id_t segment_docs : {500000, 7142871, 100000000}) {
    for (const double lead : {0.0001, 0.001, 0.02, 0.2, 0.9}) {
      for (const double excluded : {0.0001, 0.01, 0.3, 0.98}) {
        for (const size_t terms : {1, 2, 64}) {
          for (const auto use : {ExcludeUse::PerDoc, ExcludeUse::PerBlock}) {
            SCOPED_TRACE(testing::Message()
                         << "segment=" << segment_docs << " lead=" << lead
                         << " excluded=" << excluded << " terms=" << terms
                         << " per_doc=" << (use == ExcludeUse::PerDoc));
            irs::PostingMeta meta;
            meta.docs_count = static_cast<uint32_t>(
              std::max(1.0, segment_docs * excluded / terms));
            meta.first = 1;
            meta.last = segment_docs;
            const std::vector<irs::detail::PostingClause> clauses(
              terms, irs::detail::PostingClause{irs::TermState{nullptr, meta}});
            const auto candidates = static_cast<uint64_t>(segment_docs * lead);
            const auto costs = [&](irs::doc_id_t span,
                                   irs::detail::SegmentFolds* folds = nullptr) {
              const irs::detail::FoldReachScope reach{{span, folds}};
              return irs::detail::ExcludeCosts{std::span{clauses}, {},
                                               candidates,         candidates,
                                               segment_docs,       use};
            };
            const auto whole = costs(0);
            const auto unit = costs(kUnitDocs);
            check(whole.Probed(), unit.Probed());
            check(whole.Windowed(), unit.Windowed());
            EXPECT_GE(unit.Best(), whole.Best());
            const auto covering = costs(segment_docs);
            EXPECT_EQ(covering.Probed(), whole.Probed());
            EXPECT_EQ(covering.Windowed(), whole.Windowed());
            EXPECT_EQ(covering.Best(), whole.Best());
            irs::detail::SegmentFolds alone{1.0};
            const auto shared = costs(kUnitDocs, &alone);
            const std::span<const irs::detail::PostingClause> lists{clauses};
            const bool beats_both =
              irs::detail::SharedFoldIsFaster(lists, 1.0, segment_docs) &&
              irs::detail::FoldProbeIsFaster(
                lists, static_cast<double>(candidates), 1.0, segment_docs,
                irs::detail::kFoldMargin);
            if (beats_both && shared.Best() < unit.Best()) {
              ++taken;
              EXPECT_EQ(shared.Probed(), ExcludeForm::Bitset);
              EXPECT_GT(shared.Best(), whole.Best());
            } else {
              EXPECT_EQ(shared.Probed(), unit.Probed());
              EXPECT_EQ(shared.Windowed(), unit.Windowed());
              EXPECT_EQ(shared.Best(), unit.Best());
            }
            irs::detail::SegmentFolds crowded{1e-9};
            const auto crowd = costs(kUnitDocs, &crowded);
            EXPECT_EQ(crowd.Probed(), unit.Probed());
            EXPECT_EQ(crowd.Windowed(), unit.Windowed());
            EXPECT_EQ(crowd.Best(), unit.Best());
          }
        }
      }
    }
  }
  EXPECT_GT(replaced, 0);
  EXPECT_GT(kept, 0);
  EXPECT_GT(taken, 0);
}

TEST(PrunedPhraseGate, bound_checks_pay_when_checked_docs_reach_the_bound) {
  EXPECT_GT(
    irs::detail::BoundCheckSaving(7.28, irs::detail::kLeafReadCost,
                                  irs::detail::kStepBaseCost, 0.36, 0.97),
    0);
  EXPECT_GT(
    irs::detail::BoundCheckSaving(8.02, irs::detail::kLeafReadCost,
                                  irs::detail::kStepBaseCost, 0.03, 0.7),
    0);
}

TEST(PrunedPhraseGate, bound_checks_cost_when_cold_leaves_are_read_anyway) {
  EXPECT_LT(
    irs::detail::BoundCheckSaving(6.54, irs::detail::kLeafReadCost,
                                  irs::detail::kStepBaseCost, 0.5, 0.13),
    0);
  EXPECT_LT(
    irs::detail::BoundCheckSaving(4.78, irs::detail::kLeafReadCost,
                                  irs::detail::kStepBaseCost, 0.7, 0.53),
    0);
}

TEST(PrunedPhraseGate, union_checks_pay_while_they_reject_term_probes) {
  EXPECT_GT(irs::detail::BoundCheckSaving(0, 2.6, 30.1, 0.25, 0.54), 0);
  EXPECT_LT(irs::detail::BoundCheckSaving(0, 2.6, 30.1, 0.9, 0.54), 0);
}

TEST_P(PrunedTopTest, conjunctions_with_nested_disjunctions) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {{"mid"}, {}, {{"half", "dense"}}},
         {{"sparse"}, {}, {{"half", "cluster"}}},
         {{"mid"}, {"rare"}, {{"dense", "holes"}}},
         {{"cluster"}, {}, {{"half", "run"}, {"dense", "mid"}}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, unions_across_block_kinds) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.should = {"rare", "half"}},
         {.should = {"sparse", "dense"}},
         {.should = {"mid", "half", "dense"}},
         {.should = {"run", "sparse"}},
         {.should = {"holes", "mid"}},
         {.should = {"single", "dense"}},
         {.should = {"cluster", "half"}},
         {.should = {"rare", "sparse", "mid", "dense", "half"}},
         {.should = {"run", "holes", "cluster"}},
         {.should = {"edge", "run"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, unions_led_by_a_much_rarer_term) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.should = {"rare", "half", "dense", "mid", "run", "holes", "cluster",
                     "common", "burst"}},
         {.should = {"rare", "mid", "cluster"}},
       }) {
    Check(shape);
  }
  AlternateRuns alternate;
  absl::Cleanup restore = [&] { _table = nullptr; };
  _table = &alternate;
  Check({.should = {"rare", "half"}});
}

TEST_P(PrunedTopTest, unions_led_by_a_dominant_term) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.should = {"burst", "half", "common"}},
         {.should = {"cluster", "half", "dense"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, unions_beside_a_term_in_almost_every_doc) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.should = {"dense", "common"}},
         {.should = {"mid", "common"}},
         {.should = {"half", "dense", "common"}},
         {.should = {"rare", "sparse", "common"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, unions_with_exclusions) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.must_not = {"mid"}, .should = {"sparse", "half"}},
         {.must_not = {"holes"}, .should = {"rare", "dense", "run"}},
         {.must_not = {"rare", "cluster"}, .should = {"mid", "dense"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, unions_merging_by_max) {
  Build();
  for (const auto& terms : std::vector<std::vector<std::string_view>>{
         {"single", "rare", "mid"},
         {"single", "edge", "dense"},
         {"run", "holes", "sparse"},
         {"cluster", "half"},
       }) {
    SCOPED_TRACE(absl::StrJoin(terms, " "));
    irs::BooleanFilter filter;
    absl::flat_hash_map<doc_id_t, irs::score_t> best;
    for (const auto term : terms) {
      filter.Add(Clause(term), irs::Occur::Should);
      irs::BooleanFilter alone;
      alone.Add(Clause(term), irs::Occur::Should);
      alone.SetMinShouldMatch(1);
      for (const auto& [doc, score] : Matches(alone)) {
        auto [it, fresh] = best.try_emplace(doc, score);
        if (!fresh) {
          it->second = std::max(it->second, score);
        }
      }
    }
    filter.SetMinShouldMatch(1);
    filter.SetMergeType(irs::ScoreMergeType::Max);
    const auto matches = Matches(filter);
    ASSERT_EQ(best.size(), matches.size());
    for (const auto& [doc, score] : matches) {
      const auto it = best.find(doc);
      ASSERT_NE(it, best.end()) << doc;
      ASSERT_TRUE(AlmostEqual(it->second, score))
        << doc << " " << it->second << " " << score;
    }
    CheckRanking(filter);
  }
}

TEST_P(PrunedTopTest, nested_groups_score_as_their_parts) {
  Build();
  using Scores = absl::flat_hash_map<doc_id_t, irs::score_t>;
  const auto alone = [&](irs::Filter::ptr leaf) {
    irs::BooleanFilter filter;
    filter.Add(std::move(leaf), irs::Occur::Should);
    filter.SetMinShouldMatch(1);
    return Matches(filter);
  };
  const auto term = [&](std::string_view value) {
    irs::BooleanFilter filter;
    filter.Add(Clause(value), irs::Occur::Should);
    filter.SetMinShouldMatch(1);
    return Matches(filter);
  };
  const auto both = [](const Scores& lhs, const Scores& rhs) {
    Scores out;
    for (const auto& [doc, score] : lhs) {
      if (const auto it = rhs.find(doc); it != rhs.end()) {
        out.emplace(doc, score + it->second);
      }
    }
    return out;
  };
  const auto either = [](Scores lhs, const Scores& rhs,
                         irs::ScoreMergeType merge) {
    for (const auto& [doc, score] : rhs) {
      auto [it, fresh] = lhs.try_emplace(doc, score);
      if (!fresh) {
        it->second = merge == irs::ScoreMergeType::Max
                       ? std::max(it->second, score)
                       : it->second + score;
      }
    }
    return lhs;
  };
  const auto group = [](irs::Occur occur, std::string_view a,
                        std::string_view b, irs::ScoreMergeType merge) {
    auto filter = std::make_unique<irs::BooleanFilter>();
    filter->Add(Clause(a), occur);
    filter->Add(Clause(b), occur);
    if (occur == irs::Occur::Should) {
      filter->SetMinShouldMatch(1);
    }
    filter->SetMergeType(merge);
    return filter;
  };
  const auto check = [&](const irs::Filter& filter, const Scores& expected) {
    const auto matches = Matches(filter);
    ASSERT_EQ(expected.size(), matches.size());
    for (const auto& [doc, score] : matches) {
      const auto it = expected.find(doc);
      ASSERT_NE(it, expected.end()) << doc;
      ASSERT_TRUE(AlmostEqual(it->second, score))
        << doc << " " << it->second << " " << score;
    }
    CheckRanking(filter);
  };
  for (const auto& [x, a, b] : std::vector<std::array<std::string_view, 3>>{
         {"mid", "dense", "half"},
         {"sparse", "common", "dense"},
         {"doc", "single", "edge"},
       }) {
    SCOPED_TRACE(absl::StrCat(x, " ", a, " ", b));
    const auto xs = term(x);
    const auto as = term(a);
    const auto bs = term(b);
    {
      irs::BooleanFilter filter;
      filter.Add(Clause(x), irs::Occur::Should);
      filter.Add(group(irs::Occur::Must, a, b, irs::ScoreMergeType::Sum),
                 irs::Occur::Should);
      filter.SetMinShouldMatch(1);
      check(filter, either(xs, both(as, bs), irs::ScoreMergeType::Sum));
    }
    for (const auto merge :
         {irs::ScoreMergeType::Sum, irs::ScoreMergeType::Max}) {
      irs::BooleanFilter filter;
      filter.Add(Clause(x), irs::Occur::Must);
      filter.Add(group(irs::Occur::Should, a, b, merge), irs::Occur::Must);
      check(filter, both(xs, either(as, bs, merge)));
    }
    {
      irs::BooleanFilter filter;
      filter.Add(Clause(x), irs::Occur::Must);
      filter.Add(Clause(a), irs::Occur::Should);
      filter.Add(Clause(b), irs::Occur::Should);
      filter.SetMinShouldMatch(1);
      check(filter, both(xs, either(as, bs, irs::ScoreMergeType::Sum)));
    }
  }
  {
    SCOPED_TRACE("mid (all dense)");
    irs::BooleanFilter filter;
    filter.Add(Clause("mid"), irs::Occur::Must);
    auto inner = std::make_unique<irs::BooleanFilter>();
    inner->Add(std::make_unique<irs::All>(), irs::Occur::Should);
    inner->Add(Clause("dense"), irs::Occur::Should);
    inner->SetMinShouldMatch(1);
    filter.Add(std::move(inner), irs::Occur::Must);
    check(filter,
          both(term("mid"), either(alone(std::make_unique<irs::All>()),
                                   term("dense"), irs::ScoreMergeType::Sum)));
  }
  {
    SCOPED_TRACE("sparse (half dense burst pfx0 .. pfx99)");
    std::vector<std::string> words{"half", "dense", "burst"};
    for (size_t i = 0; i != 100; ++i) {
      words.push_back(absl::StrCat("pfx", i));
    }
    auto inner = std::make_unique<irs::BooleanFilter>();
    Scores sums;
    for (const auto& word : words) {
      inner->Add(Clause(word), irs::Occur::Should);
      sums = either(std::move(sums), term(word), irs::ScoreMergeType::Sum);
    }
    inner->SetMinShouldMatch(1);
    irs::BooleanFilter filter;
    filter.Add(Clause("sparse"), irs::Occur::Must);
    filter.Add(std::move(inner), irs::Occur::Must);
    check(filter, both(term("sparse"), sums));
    auto boosted = std::make_unique<irs::BooleanFilter>();
    boosted->Add(Clause("common"), irs::Occur::Must);
    auto scores = term("common");
    for (const auto& word : words) {
      boosted->Add(Clause(word), irs::Occur::Should);
    }
    for (auto& [doc, score] : scores) {
      if (const auto it = sums.find(doc); it != sums.end()) {
        score += it->second;
      }
    }
    irs::BooleanFilter nested;
    nested.Add(Clause("sparse"), irs::Occur::Must);
    nested.Add(std::move(boosted), irs::Occur::Must);
    check(nested, both(term("sparse"), scores));
  }
}

TEST_P(PrunedTopTest, groups_matching_every_doc_add_their_own_score) {
  using Texts = std::vector<std::string_view>;
  using Scores = absl::flat_hash_map<doc_id_t, irs::score_t>;
  Build(PhrasesText);
  const irs::ConstantScore constant{2.f};
  const auto add = [](irs::BooleanFilter& filter, std::string_view text,
                      irs::Occur occur) {
    if (const Texts parts = absl::StrSplit(text, ' '); parts.size() > 1) {
      filter.Add(PhraseOf(parts), occur);
    } else {
      filter.Add(Clause(text), occur);
    }
  };
  const auto alone = [&](std::string_view text) {
    irs::BooleanFilter filter;
    add(filter, text, irs::Occur::Should);
    filter.SetMinShouldMatch(1);
    return Matches(filter);
  };
  const auto check = [&](std::string_view lead, std::string_view excluded,
                         bool by_groups, const std::vector<Texts>& groups,
                         irs::ScoreMergeType outer, irs::ScoreMergeType inner,
                         bool scores_all) {
    SCOPED_TRACE(absl::StrCat(
      lead, " -", excluded, by_groups ? " in " : " ", groups.size(),
      " groups of ", groups.front().size(), ", max ",
      outer == irs::ScoreMergeType::Max, " ", inner == irs::ScoreMergeType::Max,
      ", constant ", scores_all));
    const auto merge = [](irs::score_t& to, irs::score_t score,
                          irs::ScoreMergeType type) {
      to = type == irs::ScoreMergeType::Max ? std::max(to, score) : to + score;
    };
    irs::BooleanFilter filter;
    filter.SetMergeType(outer);
    add(filter, lead, irs::Occur::Must);
    auto expected = alone(lead);
    if (!excluded.empty()) {
      if (!by_groups) {
        add(filter, excluded, irs::Occur::MustNot);
      }
      for (const auto& [doc, _] : alone(excluded)) {
        expected.erase(doc);
      }
    }
    for (const auto& texts : groups) {
      auto group = std::make_unique<irs::BooleanFilter>();
      group->SetMergeType(inner);
      if (by_groups) {
        add(*group, excluded, irs::Occur::MustNot);
      }
      Scores own;
      for (const auto text : texts) {
        add(*group, text, irs::Occur::Should);
        for (const auto& [doc, score] : alone(text)) {
          merge(own[doc], score, inner);
        }
      }
      for (size_t i = 0; i != 2; ++i) {
        auto all = std::make_unique<irs::All>();
        all->SetScorer(scores_all ? static_cast<const irs::Scorer*>(&constant)
                                  : &irs::Unscored::Instance());
        group->Add(std::move(all), irs::Occur::Should);
      }
      group->SetMinShouldMatch(1);
      filter.Add(std::move(group), irs::Occur::Must);
      for (auto& [doc, score] : expected) {
        auto sum = own[doc];
        if (scores_all) {
          merge(sum, 2.f, inner);
          merge(sum, 2.f, inner);
        }
        merge(score, sum, outer);
      }
    }
    const auto matches = Matches(filter);
    ASSERT_EQ(expected.size(), matches.size());
    for (const auto& [doc, score] : matches) {
      ASSERT_FLOAT_EQ(expected.at(doc), score) << doc;
      if (!scores_all) {
        ASSERT_EQ(expected.at(doc), score) << doc;
      }
    }
    CheckRanking(filter);
  };
  constexpr auto kSum = irs::ScoreMergeType::Sum;
  constexpr auto kMax = irs::ScoreMergeType::Max;
  for (const auto& [outer, inner, scores_all] :
       {std::tuple{kSum, kSum, false}, std::tuple{kMax, kMax, false},
        std::tuple{kSum, kMax, false}, std::tuple{kSum, kSum, true}}) {
    for (const auto& [excluded, by_groups] :
         {std::pair{"", false}, std::pair{"honor", false},
          std::pair{"honor", true}}) {
      for (const auto& groups : std::vector<std::vector<Texts>>{
             {{}},
             {{"band"}},
             {{"brass band"}},
             {{"band", "alpha"}},
             {{"brass band", "harbor town"}},
             {{"alpha beta", "of"}},
             {{"band", "alpha"}, {"brass band", "beta"}},
           }) {
        check("club", excluded, by_groups, groups, outer, inner, scores_all);
      }
      check("town of", excluded, by_groups, {{"band", "honor"}}, outer, inner,
            scores_all);
    }
  }
}

TEST_P(PrunedTopTest, absorbed_all_docs_and_constant_leads) {
  Build();
  const irs::ConstantScore constant{2.f};
  const auto all_and = [](std::string_view a, std::string_view b) {
    auto filter = std::make_unique<irs::BooleanFilter>();
    filter->Add(std::make_unique<irs::All>(), irs::Occur::Must);
    filter->Add(Clause(a), irs::Occur::Must);
    filter->Add(Clause(b), irs::Occur::Must);
    return filter;
  };
  for (const auto& [x, a, b] : std::vector<std::array<std::string_view, 3>>{
         {"mid", "dense", "half"},
         {"sparse", "common", "dense"},
       }) {
    SCOPED_TRACE(absl::StrCat(x, " ", a, " ", b));
    CheckRanking(*all_and(a, b));
    for (const auto merge :
         {irs::ScoreMergeType::Sum, irs::ScoreMergeType::Max}) {
      irs::BooleanFilter filter;
      filter.Add(Clause(x), irs::Occur::Should);
      filter.Add(all_and(a, b), irs::Occur::Should);
      filter.SetMinShouldMatch(1);
      filter.SetMergeType(merge);
      CheckRanking(filter);
    }
  }
  for (const auto merge :
       {irs::ScoreMergeType::Sum, irs::ScoreMergeType::Max}) {
    SCOPED_TRACE(merge == irs::ScoreMergeType::Max ? "max" : "sum");
    for (const auto& [a, b] : std::vector<std::array<std::string_view, 2>>{
           {"rare", "sparse"},
           {"sparse", "mid"},
         }) {
      SCOPED_TRACE(absl::StrCat("+all +", a, " +", b, " -dense"));
      auto sparse = std::make_unique<irs::BooleanFilter>();
      sparse->Add(std::make_unique<irs::All>(), irs::Occur::Must);
      sparse->Add(Clause(a), irs::Occur::Must);
      sparse->Add(Clause(b), irs::Occur::Must);
      sparse->Add(Clause("dense"), irs::Occur::MustNot);
      CheckRanking(*sparse);
      irs::BooleanFilter either;
      either.Add(Clause("edge"), irs::Occur::Should);
      either.Add(std::move(sparse), irs::Occur::Should);
      either.SetMinShouldMatch(1);
      either.SetMergeType(merge);
      CheckRanking(either);
    }
    auto excluding = std::make_unique<irs::BooleanFilter>();
    excluding->Add(std::make_unique<irs::All>(), irs::Occur::Must);
    excluding->Add(Clause("dense"), irs::Occur::Must);
    excluding->Add(Clause("half"), irs::Occur::Must);
    excluding->Add(Clause("mid"), irs::Occur::MustNot);
    CheckRanking(*excluding);
    irs::BooleanFilter outer;
    outer.Add(Clause("sparse"), irs::Occur::Should);
    outer.Add(std::move(excluding), irs::Occur::Should);
    outer.SetMinShouldMatch(1);
    outer.SetMergeType(merge);
    CheckRanking(outer);

    auto group = std::make_unique<irs::BooleanFilter>();
    auto constant_member = Clause("dense");
    constant_member.scorer = &constant;
    group->Add(std::move(constant_member), irs::Occur::Should);
    group->Add(Clause("half"), irs::Occur::Should);
    group->SetMinShouldMatch(1);
    group->SetMergeType(merge);
    irs::BooleanFilter nested;
    nested.Add(Clause("half"), irs::Occur::Must);
    nested.Add(std::move(group), irs::Occur::Must);
    CheckRanking(nested);
  }
  for (const auto merge :
       {irs::ScoreMergeType::Sum, irs::ScoreMergeType::Max}) {
    for (const bool constant_lead : {false, true}) {
      SCOPED_TRACE(absl::StrCat("constant lead ", constant_lead, " max ",
                                merge == irs::ScoreMergeType::Max));
      irs::BooleanFilter filter;
      auto lead = Clause("half");
      if (constant_lead) {
        lead.scorer = &constant;
      }
      filter.Add(std::move(lead), irs::Occur::Must);
      filter.Add(Clause("mid"), irs::Occur::Should);
      filter.Add(Clause("dense"), irs::Occur::Should);
      filter.SetMergeType(merge);
      CheckRanking(filter);
    }
  }
}

TEST_P(PrunedTopTest, phrases_left_alone_in_unions) {
  Build();
  for (const auto other : {"edge", "single", "holes"}) {
    SCOPED_TRACE(other);
    irs::BooleanFilter filter;
    filter.Add(PhraseOf({"run", "run"}), irs::Occur::Should);
    filter.Add(Clause(other), irs::Occur::Should);
    filter.SetMinShouldMatch(1);
    CheckRanking(filter);
  }
}

TEST_P(PrunedTopTest, phrases_matching_most_candidates_in_unions) {
  Build(PhrasesText);
  for (const auto& terms : std::vector<std::vector<std::string_view>>{
         {"of"},
         {"band", "town"},
         {"medal", "honor", "club"},
       }) {
    SCOPED_TRACE(absl::StrJoin(terms, " "));
    irs::BooleanFilter filter;
    filter.Add(PhraseOf({"pad", "pad"}), irs::Occur::Should);
    for (const auto term : terms) {
      filter.Add(Clause(term), irs::Occur::Should);
    }
    filter.SetMinShouldMatch(1);
    CheckRanking(filter);
  }
}

TEST_P(PrunedTopTest, sloppy_phrases_in_unions) {
  Build(PhrasesText);
  auto phrase = PhraseOf({"brass", "band"});
  static_cast<irs::ByPhrase&>(*phrase).mutable_options()->set_slop(1);
  irs::BooleanFilter filter;
  filter.Add(std::move(phrase), irs::Occur::Should);
  filter.Add(Clause("town"), irs::Occur::Should);
  filter.SetMinShouldMatch(1);
  CheckRanking(filter);
}

TEST_P(PrunedTopTest, constant_roots_rank_like_the_exhaustive_plan) {
  Build();
  CheckRanking(irs::All{});
  irs::BooleanFilter filter;
  filter.Add(std::make_unique<irs::All>(), irs::Occur::Must);
  filter.Add(Clause("dense"), irs::Occur::MustNot);
  CheckRanking(filter);
}

TEST_P(PrunedTopTest, prefix_exclusions) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.should = {"mid", "dense"}, .must_not_prefixes = {"pfx"}},
         {.should = {"rare", "half", "sparse"}, .must_not_prefixes = {"pfx"}},
         {.must = {"mid", "dense"}, .must_not_prefixes = {"pfx"}},
         {.must = {"half"}, .must_not_prefixes = {"pfx1"}},
         {.must = {"dense", "half"}, .must_not_prefixes = {"pfx"}},
         {.must = {"common"}, .must_not_prefixes = {"pfx"}},
         {.must = {"rare"}, .must_not_prefixes = {"pfx"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, prefix_unions_across_block_kinds) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.should_prefixes = {"pfx"}},
         {.should_prefixes = {"m"}},
         {.should_prefixes = {"s"}},
         {.should_prefixes = {"h"}},
         {.should_prefixes = {"r"}},
         {.should_prefixes = {"c"}},
         {.should_prefixes = {"d"}},
         {.should_prefixes = {"pfx1", "m"}},
         {.should = {"half"}, .should_prefixes = {"pfx"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, prefixes_summing_their_terms) {
  Build();
  for (const std::string_view prefix : {"pfx", "m", "s", "h", "d"}) {
    SCOPED_TRACE(prefix);
    irs::ByPrefix filter;
    *filter.mutable_field_id() = kBodyId;
    filter.mutable_options()->term =
      irs::bstring{irs::ViewCast<irs::byte_type>(prefix)};
    filter.mutable_options()->merge = irs::ScoreMergeType::Sum;
    CheckRanking(filter);
  }
}

TEST_P(PrunedTopTest, prefix_term_stats_outlive_the_collector) {
  Build();
  for (const auto merge :
       {irs::ScoreMergeType::Max, irs::ScoreMergeType::Sum}) {
    for (const std::string_view prefix : {"si", "m", "h", "pfx"}) {
      SCOPED_TRACE(absl::StrCat(prefix, " ", magic_enum::enum_name(merge)));
      irs::ByPrefix filter;
      *filter.mutable_field_id() = kBodyId;
      filter.mutable_options()->term =
        irs::bstring{irs::ViewCast<irs::byte_type>(prefix)};
      filter.mutable_options()->merge = merge;
      filter.SetScorer(_ranking);
      CheckRanking(filter);
    }
  }
}

TEST_P(PrunedTopTest, phrases_bound_candidates_before_reading_dense_terms) {
  Build(PhrasesText);
  for (const auto& parts : std::vector<std::vector<std::string_view>>{
         {"harbor", "town"},
         {"medal", "of", "honor"},
         {"visit", "port*"},
         {"harb*", "town"},
         {"town", "of"},
       }) {
    SCOPED_TRACE(absl::StrJoin(parts, " "));
    CheckRanking(*PhraseOf(parts));
  }
}

TEST_P(PrunedTopTest, phrases_probe_dense_terms_when_most_candidates_pass) {
  Build(PhrasesText);
  CheckRanking(*PhraseOf(std::vector<std::string_view>{"brass", "band"}));
}

TEST_P(PrunedTopTest, phrases_ranked_by_a_scorer_without_bounds) {
  Build(PhrasesText);
  const irs::IndriDirichlet indri;
  _ranking = &indri;
  for (const auto& parts : std::vector<std::vector<std::string_view>>{
         {"brass", "band"},
         {"of", "of"},
       }) {
    SCOPED_TRACE(absl::StrJoin(parts, " "));
    CheckRanking(*PhraseOf(parts));
  }
  irs::BooleanFilter phrases;
  phrases.Add(PhraseOf({"brass", "band"}), irs::Occur::Should);
  phrases.Add(PhraseOf({"harbor", "town"}), irs::Occur::Should);
  phrases.SetMinShouldMatch(1);
  CheckRanking(phrases);
}

TEST_P(PrunedTopTest, phrase_shapes_without_score_bounds) {
  const irs::IndriDirichlet indri;
  const auto ks = std::span<const size_t>{kHintK}.first(1);
  const auto runs = std::span<const Run>{kHintPhraseRuns}.first(1);
  Build(HintText);
  _ranking = &indri;
  {
    SCOPED_TRACE("a scorer without bounds");
    CheckPhraseShapes(ks, runs);
  }
  Build(HintText);
  for (const irs::Scorer* scorer : {static_cast<const irs::Scorer*>(&_scorer),
                                    static_cast<const irs::Scorer*>(&indri)}) {
    SCOPED_TRACE(absl::StrCat("a field without score bounds, ",
                              scorer == &indri ? "indri" : "bm25"));
    _ranking = scorer;
    CheckPhraseShapes(ks, runs);
  }
}

TEST_P(PrunedTopTest, a_lone_phrase_beside_an_unscored_all) {
  Build(PhrasesText);
  irs::BooleanFilter filter;
  auto all = std::make_unique<irs::All>();
  all->SetBoost(0.f);
  filter.Add(std::move(all), irs::Occur::Must);
  filter.Add(PhraseOf({"brass", "band"}), irs::Occur::Must);
  CheckRanking(filter);
}

TEST_P(PrunedTopTest, phrases_with_repeated_terms) {
  Build(PhrasesText);
  for (const auto& parts : std::vector<std::vector<std::string_view>>{
         {"brass", "brass"},
         {"brass", "brass", "band"},
         {"of", "of"},
         {"brass", "brass", "brass", "brass"},
       }) {
    SCOPED_TRACE(absl::StrJoin(parts, " "));
    CheckRanking(*PhraseOf(parts));
  }
  for (const auto occur : {irs::Occur::Should, irs::Occur::Must}) {
    CheckMixed({{{"brass", "brass"}}, {"band"}, {}}, occur);
    CheckMixed({{{"of", "of"}}, {"town"}, {}}, occur);
  }
}

TEST_P(PrunedTopTest, phrases_with_terms_denser_than_the_lead) {
  Build(PhrasesText);
  for (const auto& parts : std::vector<std::vector<std::string_view>>{
         {"zephyr", "alpha", "beta"},
         {"zephyr", "alpha"},
         {"beta", "zephyr"},
         {"omega", "alpha"},
       }) {
    SCOPED_TRACE(absl::StrJoin(parts, " "));
    const auto filter = PhraseOf(parts);
    const auto matches = Matches(*filter);
    size_t expected = 0;
    for (doc_id_t i = 0; i != kDocs; ++i) {
      if (HasPhrase(PhrasesText(i), parts)) {
        ++expected;
        ASSERT_TRUE(matches.contains(i)) << i;
      }
    }
    ASSERT_EQ(expected, matches.size());
    CheckRanking(*filter);
  }
  for (const auto occur : {irs::Occur::Should, irs::Occur::Must}) {
    CheckMixed({{{"zephyr", "alpha", "beta"}}, {"town"}, {}}, occur);
  }
}

TEST_P(PrunedTopTest, unions_with_phrases) {
  Build(PhrasesText);
  for (const auto& shape : std::vector<Mixed>{
         {{{"harbor", "town"}}, {"of"}, {}},
         {{{"medal", "of", "honor"}, {"harbor", "town"}}, {"town"}, {}},
         {{{"visit", "port*"}}, {"pad"}, {}},
         {{{"harbor", "town"}, {"medal", "of", "honor"}}, {}, {}},
         {{{"harb*", "town"}}, {"of", "medal"}, {}},
         {{{"harbor", "town"}}, {"of", "honor"}, {"medal"}},
       }) {
    CheckMixed(shape, irs::Occur::Should);
  }
}

TEST_P(PrunedTopTest, conjunctions_with_phrases) {
  Build(PhrasesText);
  for (const auto& shape : std::vector<Mixed>{
         {{{"town", "of"}}, {"club"}, {}},
         {{{"town", "of"}}, {"club", "pad"}, {}},
         {{{"town", "of"}}, {"club"}, {"harbor"}},
         {{{"town", "port*"}}, {"club"}, {}},
         {{{"harbor", "town"}}, {"of"}, {}},
         {{{"medal", "of", "honor"}}, {"town"}, {}},
       }) {
    CheckMixed(shape, irs::Occur::Must);
  }
}

TEST_P(PrunedTopTest, phrases_with_open_gaps) {
  constexpr auto kOpen = irs::pos_limits::kOpenGap;
  Build(PhrasesText);
  for (const auto& parts : std::vector<std::vector<std::string_view>>{
         {"harbor", "town"},
         {"town", "of"},
         {"medal", "of", "honor"},
         {"brass", "brass", "band"},
         {"visit", "port*"},
         {"harb*", "o*"},
       }) {
    SCOPED_TRACE(absl::StrJoin(parts, " ... "));
    CheckRanking(*PhraseOf(parts, kOpen));
  }
  for (const auto occur : {irs::Occur::Should, irs::Occur::Must}) {
    for (const auto& shape : std::vector<Mixed>{
           {{{"town", "of"}}, {"club"}, {}, kOpen},
           {{{"harbor", "band"}}, {"of", "medal"}, {}, kOpen},
           {{{"brass", "band"}, {"medal", "honor"}}, {"club"}, {}, kOpen},
           {{{"town", "port*"}}, {"club"}, {}, kOpen},
           {{{"town", "of"}}, {"club"}, {"harbor"}, kOpen},
         }) {
      CheckMixed(shape, occur);
    }
  }
}

TEST_P(PrunedTopTest, profiled_phrase_parts_rank_the_same) {
  Build(PhrasesText);
  const auto check = [&](std::string_view trace, irs::Filter::ptr phrase,
                         auto other, irs::Occur occur) {
    SCOPED_TRACE(trace);
    irs::BooleanFilter filter;
    std::vector<const irs::Filter*> filters{&filter, phrase.get()};
    if constexpr (std::is_same_v<decltype(other), irs::Filter::ptr>) {
      filters.push_back(other.get());
    }
    filter.Add(std::move(phrase), occur);
    filter.Add(std::move(other), occur);
    if (occur == irs::Occur::Should) {
      filter.SetMinShouldMatch(1);
    }
    irs::QueryProfile profile{filters, true};
    _profile = &profile;
    CheckRanking(filter);
    _profile = nullptr;
    EXPECT_TRUE(absl::c_any_of(profile.Slots(), [](const auto& slot) {
      return slot.node == 1 && slot.executed->calls.load() != 0;
    }));
  };
  const auto phrase = [](std::string_view first, std::string_view second) {
    return PhraseOf(std::vector<std::string_view>{first, second});
  };
  check("\"town of\" club", phrase("town", "of"), Clause("club"),
        irs::Occur::Must);
  check("\"harbor town\" | of", phrase("harbor", "town"), Clause("of"),
        irs::Occur::Should);
  check("\"town of\" | zephyr", phrase("town", "of"), Clause("zephyr"),
        irs::Occur::Should);
  check("\"town ~ of\" club", GappedPhraseOf("town", "of"), Clause("club"),
        irs::Occur::Must);
  check("\"town ~ of\" | zephyr", GappedPhraseOf("town", "of"),
        Clause("zephyr"), irs::Occur::Should);
  check("\"visit ~ port*\" club", GappedPhraseOf("visit", "port*"),
        Clause("club"), irs::Occur::Must);
  check("\"visit ~ port*\" | medal", GappedPhraseOf("visit", "port*"),
        Clause("medal"), irs::Occur::Should);
  check("\"town ~ o*\" club", GappedPhraseOf("town", "o*"), Clause("club"),
        irs::Occur::Must);
  auto both = std::make_unique<irs::BooleanFilter>();
  both->Add(Clause("alpha"), irs::Occur::Must);
  both->Add(Clause("beta"), irs::Occur::Must);
  check("\"harbor town\" | (alpha beta)", phrase("harbor", "town"),
        irs::Filter::ptr{std::move(both)}, irs::Occur::Should);
}

TEST_P(PrunedTopTest, required_terms_with_optional_ones) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.must = {"mid"}, .should = {"half", "dense"}},
         {.must = {"sparse"}, .should = {"rare", "cluster"}},
         {.must = {"cluster", "dense"}, .should = {"half"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, required_term_merges_optional_ones_sparser_than_it) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.must = {"half"}, .should = {"dense", "common"}},
         {.must = {"dense"}, .should = {"half"}},
         {.must = {"common"}, .should = {"dense", "mid"}},
         {.must = {"half"}, .should = {"burst"}},
         {.must = {"common"}, .should = {"half", "cluster", "run"}},
         {.must = {"sparse"}, .should = {"mid"}},
         {.must = {"rare"}, .should = {"mid", "sparse"}},
         {.must = {"mid"}, .should = {"sparse", "cluster", "holes"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, required_term_with_sparser_optional_ones) {
  Build();
  for (const auto& shape : std::vector<Shape>{
         {.must = {"half"}, .should = {"mid", "sparse"}},
         {.must = {"dense"}, .should = {"rare", "cluster", "run"}},
         {.must = {"half"}, .should = {"holes"}},
         {.must = {"dense"}, .should = {"mid", "single"}},
         {.must = {"half"}, .should = {"edge", "rare"}},
       }) {
    Check(shape);
  }
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_without_deletes) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::None);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_deletes_in_arrays) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Arrays);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_deletes_in_bitsets) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Bitsets);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_deletes_in_runs) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Runs);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_mixed_deletes) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Mixed);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_deletes_in_one_array) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Array);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_deletes_in_one_bitset) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Bitset);
}

TEST_P(PrunedTopTest, hinted_plans_rank_the_same_with_deletes_in_one_run) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHints(Deletes::Run);
}

TEST_P(PrunedTopTest, hinted_phrase_plans_rank_the_same) {
  if (!HintsRun()) {
    GTEST_SKIP() << "only mapped files and the object store miss pages";
  }
  CheckHintedPhrases();
}

INSTANTIATE_TEST_SUITE_P(
  pruned_top_test, PrunedTopTest,
  ::testing::Combine(::testing::Values(
    tests::kMemoryDirParam, tests::DirParam{"local", &tests::LocalDirectory},
    tests::DirParam{"sim", &tests::ObjectStoreDirectory},
    tests::DirParam{"scripted", &tests::ScriptedDirectory})),
  PrunedTopTest::to_string);

}  // namespace
