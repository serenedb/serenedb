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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_split.h>
#include <benchmark/benchmark.h>
#include <linux/perf_event.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iresearch/analysis/pipeline_tokenizer.hpp>
#include <iresearch/analysis/split_by_non_alpha_tokenizer.hpp>
#include <iresearch/analysis/stemming_tokenizer.hpp>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/count/make.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <iresearch/utils/string.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "index_dir.hpp"
#include "insert_field.hpp"
#include "test_alloc.hpp"
#include "test_resources.hpp"

namespace {

constexpr irs::field_id kStoreId = 1;
constexpr irs::field_id kPlainId = 2;
constexpr irs::field_id kPositionalId = 3;
constexpr irs::field_id kNormBase = 16;
constexpr size_t kSegmentDocs = 10000;
constexpr size_t kTopK = 10;

class Instructions {
 public:
  Instructions() {
    perf_event_attr attr{};
    attr.type = PERF_TYPE_HARDWARE;
    attr.size = sizeof(attr);
    attr.config = PERF_COUNT_HW_INSTRUCTIONS;
    attr.exclude_kernel = 1;
    attr.exclude_hv = 1;
    _fd = static_cast<int>(syscall(__NR_perf_event_open, &attr, 0, -1, -1, 0));
  }

  ~Instructions() {
    if (_fd >= 0) {
      close(_fd);
    }
  }

  bool Open() const noexcept { return _fd >= 0; }

  uint64_t Read() const {
    uint64_t value = 0;
    if (_fd < 0 || read(_fd, &value, sizeof(value)) != sizeof(value)) {
      return 0;
    }
    return value;
  }

 private:
  int _fd = -1;
};

const irs::BM25& Bm25() {
  static const irs::BM25 kScorer;
  return kScorer;
}

const char* CorpusPath() {
  const char* path = std::getenv("PHRASE_CORPUS");
  return path ? path : "/mnt/data/searchbench/wiki_small/corpus.json";
}

const std::vector<std::string>& Docs() {
  static const auto docs = [] {
    const char* limit_env = std::getenv("PHRASE_DOCS");
    const size_t limit =
      limit_env ? std::strtoull(limit_env, nullptr, 10) : 100000;
    std::vector<std::string> out;
    out.reserve(limit);
    std::ifstream in{CorpusPath()};
    std::string line;
    constexpr std::string_view kKey = "\"text\": \"";
    while (out.size() < limit && std::getline(in, line)) {
      const auto begin = line.find(kKey);
      const auto end = line.rfind("\"}");
      if (begin == std::string::npos || end == std::string::npos ||
          end < begin + kKey.size()) {
        continue;
      }
      out.emplace_back(
        line.substr(begin + kKey.size(), end - begin - kKey.size()));
    }
    std::fprintf(stderr, "[corpus] %zu docs\n", out.size());
    return out;
  }();
  return docs;
}

irs::analysis::Tokenizer::ptr MakeNonAlpha() {
  return irs::analysis::SplitByNonAlphaTokenizer::Make(
    {.case_convert = irs::Case::Lower}, tests::MakeCtx());
}

irs::analysis::Tokenizer::ptr MakeText() {
  return irs::analysis::TextTokenizer::Make({}, tests::MakeCtx());
}

irs::analysis::Tokenizer::ptr MakeStem() {
  irs::analysis::Tokenizers children{TestAccount()};
  children.push_back(irs::analysis::TextTokenizer::Make({}, tests::MakeCtx()));
  children.push_back(irs::analysis::StemmingTokenizer::Make(
    {.locale = duckdb::text::Locale::FromName("en")}, tests::MakeCtx()));
  return irs::MakeTrackedObject<irs::analysis::PipelineTokenizer>(
    TestAccount(), std::move(children));
}

struct Dictionary {
  const char* name;
  irs::analysis::Tokenizer::ptr (*make)();
};

constexpr Dictionary kDictionaries[] = {
  {"nonalpha", &MakeNonAlpha},
  {"text", &MakeText},
  {"stem", &MakeStem},
};

struct Field {
  irs::field_id Id() const { return id; }
  irs::analysis::Tokenizer& GetTokens() const { return *tokenizer; }
  std::string_view Value() const noexcept { return value; }
  irs::IndexFeatures GetIndexFeatures() const noexcept { return features; }

  irs::analysis::Tokenizer* tokenizer{};
  std::string_view value;
  irs::field_id id{};
  irs::IndexFeatures features{};
};

struct Index {
  tests::Reader reader;
};

constinit std::array<std::unique_ptr<Index>, std::size(kDictionaries)>
  gIndexes{};

const Index& IndexOf(size_t dictionary) {
  auto& index = gIndexes[dictionary];
  if (index) {
    return *index;
  }
  const auto& docs = Docs();
  const auto& spec = kDictionaries[dictionary];
  const auto path =
    std::filesystem::temp_directory_path() / "sdb-bench-recheck" / spec.name;
  std::filesystem::remove_all(path);
  std::filesystem::create_directories(path);
  index = std::make_unique<Index>();
  auto* db = &irs::DuckDBEngine::Instance().instance();
  auto& fs = duckdb::FileSystem::GetFileSystem(*db);
  const auto root = path.string();
  tests::IndexDir dir{*db, fs, root};
  tests::IndexOptions writer_opts;
  writer_opts.scorer = &Bm25();
  writer_opts.fields =
    tests::FieldOptions({}, DEFAULT_ROW_GROUP_SIZE, {},
                        [](irs::field_id id) { return id + kNormBase; });
  auto writer = dir.Session(std::move(writer_opts));
  auto plain_tokens = spec.make();
  auto positional_tokens = spec.make();
  Field plain{.tokenizer = plain_tokens.get(),
              .id = kPlainId,
              .features = irs::IndexFeatures::Freq | irs::IndexFeatures::Norm};
  Field positional{.tokenizer = positional_tokens.get(),
                   .id = kPositionalId,
                   .features = irs::IndexFeatures::Freq |
                               irs::IndexFeatures::Pos |
                               irs::IndexFeatures::Norm};
  duckdb::Vector one{duckdb::LogicalType::VARCHAR, 1};
  for (size_t begin = 0; begin < docs.size(); begin += kSegmentDocs) {
    auto& batch = writer;
    const auto end = std::min(docs.size(), begin + kSegmentDocs);
    for (size_t i = begin; i < end; ++i) {
      plain.value = docs[i];
      positional.value = docs[i];
      auto doc = batch.Insert();
      tests::InsertField(doc, plain);
      tests::InsertField(doc, positional);
      auto& column =
        doc.Columns()->OpenColumn(kStoreId, duckdb::LogicalType::VARCHAR);
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(one)[0] =
        duckdb::string_t{docs[i].data(), static_cast<uint32_t>(docs[i].size())};
      column.Append(doc.DocId() - irs::doc_limits::min(), one, 1);
    }
    dir.Commit(writer);
  }
  index->reader = dir.Read();
  std::fprintf(stderr, "[index] %-8s %zu segments\n", spec.name,
               index->reader.size());
  return *index;
}

std::string Analyze(irs::analysis::Tokenizer& tokenizer,
                    std::string_view word) {
  irs::ValueAnalyzer analyzer{TestAlloc()};
  irs::ValueTokens<irs::TokenLayout::Terms> tokens{TestAlloc()};
  analyzer.Analyze(
    tokenizer,
    duckdb::string_t{word.data(), static_cast<uint32_t>(word.size())}, tokens);
  if (tokens.terms().empty()) {
    return std::string{word};
  }
  const auto& term = tokens.terms().front();
  return std::string{term.GetData(), term.GetSize()};
}

irs::ByPhraseOptions Parse(std::string_view text,
                           irs::analysis::Tokenizer& tokenizer) {
  irs::ByPhraseOptions phrase{TestAccount()};
  uint32_t min = 1;
  uint32_t max = 1;
  for (const auto word : absl::StrSplit(text, ' ', absl::SkipEmpty())) {
    if (word == "?") {
      ++min;
      ++max;
      continue;
    }
    if (word.starts_with('{')) {
      const auto comma = word.find(',');
      min += static_cast<uint32_t>(std::strtoul(
        std::string{word.substr(1, comma - 1)}.c_str(), nullptr, 10));
      const auto upper = word.substr(comma + 1, word.size() - comma - 2);
      max = upper == "*" ? irs::pos_limits::kOpenGap
                         : max + static_cast<uint32_t>(std::strtoul(
                                   std::string{upper}.c_str(), nullptr, 10));
      continue;
    }
    if (phrase.empty()) {
      min = max = 0;
    }
    if (word.starts_with('%')) {
      phrase.push_back<irs::ByWildcardOptions>(min, max) =
        irs::ByWildcardOptions{TestAccount(),
                               irs::ViewCast<irs::byte_type>(word)};
    } else if (word.ends_with('*')) {
      phrase.push_back<irs::ByPrefixOptions>(min, max).term =
        irs::ViewCast<irs::byte_type>(word.substr(0, word.size() - 1));
    } else {
      const auto term = Analyze(tokenizer, word);
      phrase.push_back<irs::ByTermOptions>(min, max).term =
        irs::ViewCast<irs::byte_type>(std::string_view{term});
    }
    min = max = 1;
  }
  return phrase;
}

struct Mode {
  const char* name;
  bool positional;
};

constexpr Mode kModes[] = {
  {"positional", true},
  {"checked", false},
};

irs::Filter::ptr MakeFilter(size_t dictionary,
                            const irs::ByPhraseOptions& phrase,
                            const Mode& mode) {
  auto filter = irs::MakeTrackedObject<irs::ByPhrase>(TestAccount());
  *filter->mutable_field_id() = mode.positional ? kPositionalId : kPlainId;
  *filter->mutable_options() = phrase;
  if (!mode.positional) {
    filter->mutable_options()->set_text(kStoreId, [dictionary] {
      return std::shared_ptr<irs::analysis::Tokenizer>{
        kDictionaries[dictionary].make()};
    });
  }
  irs::Filter::ptr root = std::move(filter);
  irs::Optimize(root);
  return root;
}

uint64_t Count(const tests::Reader& reader, const irs::Filter& filter) {
  irs::LocalBudget budget{TestAccount()};
  irs::QueryMemory query_memory{budget};
  irs::PlanMemory plan_memory{budget};
  uint64_t hits = 0;
  for (const auto& segment : reader) {
    plan_memory.Rewind();
    auto query = filter.PrepareSegment(segment, {.memory = query_memory});
    if (!query) {
      continue;
    }
    if (auto plan = irs::count::MakeRoot(*query, {.memory = plan_memory})) {
      hits += plan->Run(irs::doc_limits::min(), irs::doc_limits::eof());
    }
  }
  return hits;
}

double Scored(const tests::Reader& reader, const irs::Filter& filter,
              uint64_t& hits) {
  irs::LocalBudget budget{TestAccount()};
  irs::StatsArena stats{budget};
  irs::PreparedCollector collector{filter, Bm25(), stats, 1};
  irs::QueryMemory query_memory{budget};
  irs::PlanMemory plan_memory{budget};
  std::vector<irs::QueryBuilder::ptr> queries;
  for (const auto& segment : reader) {
    queries.emplace_back(filter.PrepareSegment(
      segment, {.memory = query_memory, .collector = collector.Get()}));
  }
  collector.Finish();
  double total = 0;
  for (const auto& query : queries) {
    if (!query || irs::QueryBuilder::IsEmpty(*query)) {
      continue;
    }
    plan_memory.Rewind();
    irs::ColumnArgsFetcher fetcher{plan_memory.Account()};
    auto node = query->PlanLead(
      {.memory = plan_memory, .scorer = &Bm25(), .fetcher = &fetcher});
    if (!node) {
      continue;
    }
    auto score = node->PrepareScore();
    for (auto doc = node->Next(); !irs::doc_limits::eof(doc);
         doc = node->Next()) {
      node->FetchScoreArgs(0);
      fetcher.Fetch(doc);
      irs::score_t value{};
      score.Score(&value, 1);
      total += value;
      ++hits;
    }
  }
  return total;
}

std::vector<irs::score_t> Top(const tests::Reader& reader,
                              const irs::Filter& filter) {
  std::vector<irs::ScoreDoc> hits(kTopK);
  irs::ExecuteTopK(reader, filter, Bm25(), kTopK, true, hits);
  std::vector<irs::score_t> scores;
  for (const auto& hit : hits) {
    if (!irs::doc_limits::eof(hit.doc)) {
      scores.emplace_back(hit.score);
    }
  }
  return scores;
}

struct Case {
  size_t dictionary;
  std::string text;
  irs::ByPhraseOptions phrase;
};

std::vector<std::unique_ptr<Case>>& Cases() {
  static std::vector<std::unique_ptr<Case>> cases;
  return cases;
}

bool Check(const Case& c) {
  const auto& index = IndexOf(c.dictionary);
  std::optional<std::pair<uint64_t, double>> expected;
  std::vector<irs::score_t> expected_top;
  bool same = true;
  for (const auto& mode : kModes) {
    const auto filter = MakeFilter(c.dictionary, c.phrase, mode);
    uint64_t hits = 0;
    const auto score = Scored(index.reader, *filter, hits);
    const auto count = Count(index.reader, *filter);
    if (count != hits) {
      same = false;
      std::fprintf(stderr, "[mismatch] %s '%s' %s: count %lu scored %lu\n",
                   kDictionaries[c.dictionary].name, c.text.c_str(), mode.name,
                   count, hits);
    }
    auto top = Top(index.reader, *filter);
    if (!expected) {
      expected.emplace(hits, score);
      expected_top = std::move(top);
      continue;
    }
    const auto same_top = std::ranges::equal(
      expected_top, top, [](irs::score_t lhs, irs::score_t rhs) {
        return std::abs(lhs - rhs) <= 1e-4f * (1 + std::abs(lhs));
      });
    if (!same_top) {
      same = false;
      std::fprintf(stderr, "[mismatch] %s '%s' %s: top %zu vs %zu, first %f\n",
                   kDictionaries[c.dictionary].name, c.text.c_str(), mode.name,
                   top.size(), expected_top.size(),
                   top.empty() ? 0.0 : static_cast<double>(top.front()));
    }
    if (expected->first != hits ||
        std::abs(expected->second - score) > 1e-3 * (1 + expected->second)) {
      same = false;
      std::fprintf(stderr,
                   "[mismatch] %s '%s' %s: hits %lu vs %lu, score %f vs %f\n",
                   kDictionaries[c.dictionary].name, c.text.c_str(), mode.name,
                   hits, expected->first, score, expected->second);
    }
  }
  return same;
}

void Measure(benchmark::State& state, auto&& body) {
  Instructions counter;
  uint64_t hits = 0;
  const auto before = counter.Read();
  for (auto _ : state) {
    hits = body();
    benchmark::DoNotOptimize(hits);
  }
  const auto after = counter.Read();
  if (counter.Open()) {
    state.counters["instructions"] = static_cast<double>(after - before) /
                                     static_cast<double>(state.iterations());
  }
  state.counters["hits"] = static_cast<double>(hits);
}

bool RegisterAll() {
  constexpr std::string_view kPhrases[] = {
    "of the",
    "united states",
    "one of the most",
    "to be or not to be",
    "the united states of america",
    "the population was at the census",
    "united ? of",
    "the {0,10} of",
    "in {0,2} united {0,1} of",
    "united st*",
    "the s*",
    "the %tion of",
    "the the",
    "of the of the",
    "the {0,20} of",
    "the {0,10} the {0,10} the",
    "of {0,5} the {0,5} of {0,5} the",
    "in {0,10} the {0,10} of {0,10} the",
    "unit* stat*",
    "th* s*",
    "th* {0,5} s*",
    "%tion of*",
    "is a village in the administrative district of",
    "according to the united states census bureau",
    "member of the house of representatives",
    "the first time in the history of",
    "he was a member of the",
    "is a village in the {0,3} district of",
    "according to the united stat* census bur*",
    "he was a {0,2} of the",
    "member of the {0,2} of representatives",
    "the %ity of california",
    "in {0,3} the {0,3} of {0,3} the {0,3} of",
    "the {0,80} of",
    "the {0,*} of",
    "united {0,*} states",
    "united {0,*} states {0,*} census",
    "america {0,*} of the",
    "of the {0,*} america",
    "the {0,*} of {0,*} the",
    "the {0,*} of {0,3} the",
    "states united the of",
    "th* {0,3} s* {0,3} of*",
    "%ity of* {0,2} cal*",
    "this wikipedia article was originally based on published by the state of "
    "queensland under license accessed on ? on ? the geo coordinates were "
    "originally computed from the published by the state of queensland under "
    "license accessed on",
    "references attribution this wikipedia article was originally based on "
    "published by the state of queensland under license accessed on",
    "was part of the {1,3} women s national volleyball team at the fivb "
    "volleyball women s world championship in {1,2} on club level she played "
    "with",
    "women s national volleyball team at the fivb volleyball women s world "
    "championship in germany on club level she played with",
    "was an australian rules footballer who played with {1,3} in the victorian "
    "football league vfl",
    "is a moth in the autostichidae family it was described by meyrick in it "
    "is found in",
    "is a moth of the depressariidae family it is found in {1,3} the wingspan "
    "is",
    "is a species of leaf beetle native to the democratic republic of the "
    "congo observed by",
    "is a species of leaf beetle native to {1,6} observed by",
    "has households the effective literacy rate i e the literacy rate of "
    "population excluding children aged and below is",
    "literacy rate {0,3} literacy rate",
    "is a village in the administrative district of gmina {1,3} within {1,3} "
    "county {1,3} voivodeship in {1,3} poland",
    "is a village {0,30} gmina {0,30} voivodeship {0,30} poland",
    "footballer {0,50} victorian football league",
    "volleyball {0,100} club level",
    "the {0,200} of",
    "wikipedia {0,40} queensland {0,40} geo coordinates {0,60} queensland",
    "was an australian rules footballer {0,80} football league",
    "women s national volley* team at the fivb volley* women s world "
    "champion* in {1,2} on club level she play* with",
    "is a moth in the %idae family it was described by {1,2} in it is found "
    "in",
    "is a %oth {0,2} the %idae family it {0,3} found in {1,3} the wingspan is",
    "was an australian rules foot* who played with {1,3} in the vic* football "
    "league vfl",
    "the state of queensland under license accessed on ? on ? the geo "
    "coordinates {0,5} the {0,3} by the state of queensland",
    "she was part of the {1,3} women s national {0,2} team at the {0,5} world "
    "championship in {1,2}",
    "of the {0,5} of the {0,5} of the {0,5} of the",
    "nation* volley* team* {0,3} fiv* volley* {0,3} champion* {0,5} club* "
    "level*",
    "volley* {0,40} champion* {0,40} club*",
    "with played she level club on germany in championship world",
  };
  auto& cases = Cases();
  for (size_t d = 0; d < std::size(kDictionaries); ++d) {
    auto tokenizer = kDictionaries[d].make();
    for (const auto text : kPhrases) {
      cases.push_back(
        std::make_unique<Case>(Case{.dictionary = d,
                                    .text = std::string{text},
                                    .phrase = Parse(text, *tokenizer)}));
    }
  }
  bool same = true;
  for (const auto& c : cases) {
    same &= Check(*c);
    std::string label{c->text};
    std::replace(label.begin(), label.end(), ' ', '_');
    const auto prefix =
      std::string{kDictionaries[c->dictionary].name} + "/" + label;
    for (const auto& mode : kModes) {
      benchmark::RegisterBenchmark(
        (prefix + "/" + mode.name + "/count").c_str(),
        [c = c.get(), &mode](benchmark::State& state) {
          const auto& index = IndexOf(c->dictionary);
          const auto filter = MakeFilter(c->dictionary, c->phrase, mode);
          Measure(state, [&] { return Count(index.reader, *filter); });
        })
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(
        (prefix + "/" + mode.name + "/scored").c_str(),
        [c = c.get(), &mode](benchmark::State& state) {
          const auto& index = IndexOf(c->dictionary);
          const auto filter = MakeFilter(c->dictionary, c->phrase, mode);
          Measure(state, [&] {
            uint64_t hits = 0;
            benchmark::DoNotOptimize(Scored(index.reader, *filter, hits));
            return hits;
          });
        })
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(
        (prefix + "/" + mode.name + "/top").c_str(),
        [c = c.get(), &mode](benchmark::State& state) {
          const auto& index = IndexOf(c->dictionary);
          const auto filter = MakeFilter(c->dictionary, c->phrase, mode);
          Measure(state, [&] { return Top(index.reader, *filter).size(); });
        })
        ->Unit(benchmark::kMillisecond);
    }
  }
  return same;
}

}  // namespace

static int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  absl::Cleanup shutdown = [] {
    gIndexes = {};
    sdb::bench::StopEngine();
  };
  benchmark::Initialize(&argc, argv);
  if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
    return 1;
  }
  if (Docs().empty()) {
    std::fprintf(stderr, "[corpus] no documents in %s, set PHRASE_CORPUS\n",
                 CorpusPath());
    return 1;
  }
  if (!RegisterAll()) {
    std::fprintf(stderr, "[mismatch] the modes disagree, not measuring\n");
    return 1;
  }
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
