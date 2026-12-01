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

#include "executor.h"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/file_system.hpp>
#include <iresearch/analysis/text_tokenizer.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/formats/hnsw/hnsw_bases.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/index/segment_list.hpp>
#include <iresearch/parser/parser.hpp>
#include <iresearch/search/count/make.hpp>
#include <iresearch/search/docs/make.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/ngram_similarity_filter.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/hits/make.hpp>
#include <iresearch/search/hits/root.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <limits>
#include <stdexcept>
#include <tuple>
#include <vector>

#include "index_builder.h"
#include "server/utils/wyhash.h"

namespace bench {
namespace {

template<typename T>
size_t HashBatch(size_t hash, const T* data, size_t size) {
  for (size_t i = 0; i != size; ++i) {
    hash = sdb::utils::WyHash(data + i, sizeof(T), hash);
  }
  return hash;
}

template<typename T, typename U>
size_t HashPairs(size_t hash, const T* docs, const U* scores, size_t size) {
  for (size_t i = 0; i != size; ++i) {
    hash = sdb::utils::WyHash(docs + i, sizeof(T), hash);
    hash = sdb::utils::WyHash(scores + i, sizeof(U), hash);
  }
  return hash;
}

bool StripSuffix(std::string_view& name, std::string_view suffix) {
  if (!name.ends_with(suffix)) {
    return false;
  }
  name.remove_suffix(suffix.size());
  return true;
}

}  // namespace

tests::Reader OpenIndex(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root) {
  const auto text = irs::ReadWhole<std::string>(
    duckdb::QueryContext{}, fs, fs.JoinPath(root, kSegmentListFile));
  std::vector<irs::WrittenSegment> segments;
  for (auto& segment :
       irs::OpenSegmentList(std::make_shared<const irs::SegmentDirectory>(
                              db, fs, std::string{root}, nullptr,
                              std::make_shared<irs::HnswBases>(), false),
                            text)) {
    segments.push_back({.segment = std::move(segment)});
  }
  tests::Reader reader;
  reader.Add(segments);
  return reader;
}

Command ParseCommand(std::string_view name) {
  Command cmd{.kind = Kind::Count};

  for (;;) {
    if (!cmd.report.print && StripSuffix(name, "_print")) {
      cmd.report.print = true;
      continue;
    }
    if (!cmd.report.hash && StripSuffix(name, "_hash")) {
      cmd.report.hash = true;
      continue;
    }
    break;
  }

  if (name == "count") {
    if (cmd.report.hash || cmd.report.print) {
      return {};
    }
    return cmd;
  }
  if (name == "docs") {
    cmd.kind = Kind::Docs;
    return cmd;
  }
  if (name == "hits") {
    cmd.kind = Kind::Hits;
    return cmd;
  }

  cmd.prune = !StripSuffix(name, "_count");
  if (!name.starts_with("top_")) {
    return {};
  }
  name.remove_prefix(4);

  const auto* const end = name.data() + name.size();
  const auto [stop, ec] = fast_float::from_chars(name.data(), end, cmd.k);
  if (ec != std::errc{} || stop != end || cmd.k == 0) {
    return {};
  }
  cmd.kind = Kind::Top;
  return cmd;
}

Executor::Executor(std::string_view path)
  : _scorer{irs::BM25::Make(irs::BM25::Options{})},
    _tokenizer{irs::analysis::TextTokenizer::Make(
      irs::analysis::TextTokenizer::Options{})},
    _reader{OpenIndex(::irs::DuckDBEngine::Instance().instance(),
                      duckdb::FileSystem::GetFileSystem(
                        ::irs::DuckDBEngine::Instance().instance()),
                      path)} {
  LoadSeeds();
}

Executor::Executor(tests::Reader reader)
  : _scorer{irs::BM25::Make(irs::BM25::Options{})},
    _tokenizer{irs::analysis::TextTokenizer::Make(
      irs::analysis::TextTokenizer::Options{})},
    _reader{std::move(reader)} {
  LoadSeeds();
}

void Executor::LoadSeeds() {
  if (const char* out = std::getenv("SBG_SEED_OUT"); out != nullptr) {
    _seed_out = std::fopen(out, "a");
  }
  if (const char* block = std::getenv("SBG_BLOCK_SEED"); block != nullptr) {
    _block_seed = std::string_view{block} == "1";
  }
  const char* in = std::getenv("SBG_SEEDS");
  if (in == nullptr) {
    return;
  }
  std::FILE* file = std::fopen(in, "r");
  if (file == nullptr) {
    throw std::runtime_error{"cannot open SBG_SEEDS"};
  }
  char* line = nullptr;
  size_t capacity = 0;
  for (ssize_t len; (len = getline(&line, &capacity, file)) > 0;) {
    std::string_view text{line, static_cast<size_t>(len)};
    if (text.ends_with('\n')) {
      text.remove_suffix(1);
    }
    const auto score_at = text.rfind('\t');
    if (score_at == std::string_view::npos) {
      continue;
    }
    _seeds[std::string{text.substr(0, score_at)}] =
      std::strtof(std::string{text.substr(score_at + 1)}.c_str(), nullptr);
  }
  std::free(line);
  std::fclose(file);
}

irs::score_t Executor::SeedOf(size_t k, std::string_view query) const {
  if (_seeds.empty()) {
    return std::numeric_limits<irs::score_t>::lowest();
  }
  const auto it = _seeds.find(absl::StrCat(k, "\t", query));
  return it == _seeds.end() ? std::numeric_limits<irs::score_t>::lowest()
                            : it->second - std::abs(it->second) * 0x1p-20f;
}

void Executor::RecordSeed(size_t k, std::string_view query,
                          size_t count) const {
  if (_seed_out == nullptr || count < k) {
    return;
  }
  auto kth = std::numeric_limits<irs::score_t>::max();
  for (const auto& hit : _results) {
    kth = std::min(kth, hit.score);
  }
  absl::FPrintF(_seed_out, "%d\t%s\t%a\n", k, query, kth);
  std::fflush(_seed_out);
}

irs::score_t Executor::BlockSeed(size_t k, const irs::Filter& filter) {
  constexpr auto kNone = std::numeric_limits<irs::score_t>::lowest();
  std::vector<irs::Filter::ptr> owned;
  std::vector<const irs::Filter*> terms;
  if (dynamic_cast<const irs::ByTerm*>(&filter) != nullptr) {
    terms.push_back(&filter);
  } else if (const auto* root =
               dynamic_cast<const irs::BooleanFilter*>(&filter);
             root != nullptr && root->Size(irs::Occur::Must) == 0 &&
             root->Size(irs::Occur::MustNot) == 0 &&
             root->Filters(irs::Occur::Should).empty() &&
             root->MinShouldMatch() <= 1 &&
             root->MergeType() == irs::ScoreMergeType::Sum &&
             root->GetBoost() == irs::kNoBoost) {
    for (const auto& term : root->Terms(irs::Occur::Should)) {
      auto boolean = std::make_unique<irs::BooleanFilter>();
      boolean->Add(irs::TermClause{term}, irs::Occur::Should);
      boolean->SetMinShouldMatch(1);
      irs::Filter::ptr one = std::move(boolean);
      irs::Optimize(one, {.scored = true});
      terms.push_back(one.get());
      owned.push_back(std::move(one));
    }
  }
  if (terms.empty()) {
    return kNone;
  }
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  std::vector<irs::ScoreDoc> hits(k);
  irs::score_t seed = kNone;
  for (const auto* one : terms) {
    irs::StatsArena stats_arena{allocator};
    irs::PreparedCollector collector_tree{*one, *_scorer, stats_arena, 1};
    std::vector<irs::QueryBuilder::ptr> queries;
    queries.reserve(_reader.size());
    for (auto& segment : _reader) {
      queries.emplace_back(
        irs::PrepareMasked(*one, segment, {.collector = collector_tree.Get()}));
    }
    collector_tree.Finish();
    std::atomic<irs::score_t> threshold{kNone};
    irs::LoserScoreCollector collector{threshold, hits};
    irs::ColumnArgsFetcher fetcher;
    for (uint32_t s = 0; s != queries.size(); ++s) {
      fetcher.Clear();
      collector.SetSegment(s);
      if (!queries[s]) {
        continue;
      }
      if (auto plan =
            irs::top::MakeRoot(*queries[s], {
                                              .scorer = *_scorer,
                                              .fetcher = fetcher,
                                              .prune = true,
                                              .bounds = true,
                                              .k = static_cast<uint32_t>(k),
                                            })) {
        plan->Seed(static_cast<uint32_t>(k), collector);
      }
    }
    if (collector.AcceptedCount() == k) {
      seed = std::max(seed, collector.ScoreThreshold());
    }
  }
  return seed == kNone ? kNone : seed - std::abs(seed) * 0x1p-20f;
}

size_t Executor::ExecuteTopK(size_t k, std::string_view query) {
  ResetResults(k);
  auto filter = ParseFilter(query, true);
  if (!filter) {
    _result_count = 0;
    return 0;
  }
  const auto seed = _block_seed ? BlockSeed(k, *filter) : SeedOf(k, query);
  if (_block_seed && std::getenv("SBG_SEED_LOG") != nullptr) {
    absl::FPrintF(stderr, "SEED\t%d\t%s\t%a\n", k, query, seed);
  }
  auto count = irs::ExecuteTopK(_reader, *filter, *_scorer, k, true,
                                std::span{_results}, seed);
  _result_count = std::min<size_t>(k, count);
  RecordSeed(k, query, count);
  return count;
}

size_t Executor::ExecuteTopKWithCount(size_t k, std::string_view query) {
  ResetResults(k);
  auto filter = ParseFilter(query, true);
  if (!filter) {
    _result_count = 0;
    return 0;
  }
  auto count =
    irs::ExecuteTopK(_reader, *filter, *_scorer, k, false, std::span{_results});
  _result_count = std::min<size_t>(k, count);
  return count;
}

size_t Executor::ExecuteCount(std::string_view query) {
  auto filter = ParseFilter(query, false);
  if (!filter) {
    return 0;
  }
  // Counting does not score, so no subtree collects statistics.
  std::vector<irs::QueryBuilder::ptr> queries;
  queries.reserve(_reader.size());
  for (auto& segment : _reader) {
    queries.emplace_back(irs::PrepareMasked(*filter, segment, {}));
  }

  size_t count = 0;
  size_t i = 0;
  for ([[maybe_unused]] auto& segment : _reader) {
    auto& query = queries[i++];
    if (!query) {
      continue;
    }
    auto plan = irs::count::MakeRoot(*query);
    if (!plan) {
      throw std::runtime_error{"no count plan for this query"};
    }
    count += plan->Run(irs::doc_limits::min(), irs::doc_limits::eof());
  }
  return count;
}

EmitResult Executor::ExecuteEmitDocs(std::string_view query, Report report) {
  auto filter = ParseFilter(query, false);
  if (!filter) {
    return {};
  }
  // Emitting documents does not score, so no subtree collects statistics.
  std::vector<irs::QueryBuilder::ptr> queries;
  queries.reserve(_reader.size());
  for (auto& segment : _reader) {
    queries.emplace_back(irs::PrepareMasked(*filter, segment, {}));
  }

  EmitResult result;
  size_t seg = 0;
  for (auto& segment : _reader) {
    auto& query = queries[seg++];
    if (!query) {
      continue;
    }
    auto plan = irs::docs::MakeRoot(*query);
    if (!plan) {
      throw std::runtime_error{"no docs plan for this query"};
    }
    const auto end =
      irs::doc_limits::min() + static_cast<irs::doc_id_t>(segment.Docs());
    for (auto min = irs::doc_limits::min(); min < end; min += kEmitWindow) {
      const auto max = std::min<irs::doc_id_t>(min + kEmitWindow, end);
      const auto n = plan->Run(min, max, _emit_docs.data());
      if (n == 0) {
        continue;
      }
      result.count += n;
      if (report.hash) {
        result.hash = HashBatch(result.hash, _emit_docs.data(), n);
      }
      if (report.print) {
        for (uint32_t i = 0; i != n; ++i) {
          absl::FPrintF(_print_out, "doc=%u\n", _emit_docs[i]);
        }
      }
    }
  }
  return result;
}

EmitResult Executor::ExecuteEmitHits(std::string_view query, Report report) {
  auto filter = ParseFilter(query, true);
  if (!filter) {
    return {};
  }
  auto& allocator = duckdb::Allocator::DefaultAllocator();
  irs::StatsArena stats{allocator};
  irs::PreparedCollector collector{*filter, *_scorer_ptr, stats, 1};
  std::vector<irs::QueryBuilder::ptr> queries;
  queries.reserve(_reader.size());
  for (auto& segment : _reader) {
    queries.emplace_back(
      irs::PrepareMasked(*filter, segment, {.collector = collector.Get()}));
  }
  collector.Finish();

  irs::ColumnArgsFetcher fetcher;
  EmitResult result;
  uint32_t seg_idx = 0;
  for (auto& segment : _reader) {
    fetcher.Clear();
    auto& query = queries[seg_idx++];
    if (!query) {
      continue;
    }
    auto plan =
      irs::hits::MakeRoot(*query, {.scorer = *_scorer_ptr, .fetcher = fetcher});
    if (!plan) {
      throw std::runtime_error{"no scored plan for this query"};
    }
    const auto end =
      irs::doc_limits::min() + static_cast<irs::doc_id_t>(segment.Docs());
    for (auto min = irs::doc_limits::min(); min < end; min += kEmitWindow) {
      const auto max = std::min<irs::doc_id_t>(min + kEmitWindow, end);
      const auto n =
        plan->Run(min, max, _emit_docs.data(), _emit_scores.data());
      if (n == 0) {
        continue;
      }
      result.count += n;
      if (report.hash) {
        // Pairwise, so the checksum does not depend on where the batch
        // boundaries happen to fall.
        result.hash =
          HashPairs(result.hash, _emit_docs.data(), _emit_scores.data(), n);
      }
      if (report.print) {
        for (uint32_t i = 0; i != n; ++i) {
          absl::FPrintF(_print_out, "doc=%u score=%.6f\n", _emit_docs[i],
                        _emit_scores[i]);
        }
      }
    }
  }
  return result;
}

size_t Executor::HashResults() const {
  std::vector<irs::ScoreDoc> hits;
  for (size_t i = 0; i != _result_count; ++i) {
    if (irs::doc_limits::valid(_results[i].doc)) {
      hits.push_back(_results[i]);
    }
  }
  absl::c_sort(hits, [](const irs::ScoreDoc& l, const irs::ScoreDoc& r) {
    return std::tie(l.score, l.segment_idx, l.doc) <
           std::tie(r.score, r.segment_idx, r.doc);
  });
  size_t hash = 0;
  for (const auto& h : hits) {
    const auto q =
      static_cast<int64_t>(std::llround(static_cast<double>(h.score) * 1e3));
    hash = HashBatch(hash, &q, 1);
    hash = HashBatch(hash, &h.doc, 1);
  }
  return hash;
}

size_t Executor::HashResultsWithCount(size_t count) const {
  return HashBatch(HashResults(), &count, 1);
}

void Executor::PrintResults() const {
  for (size_t i = 0; i != _result_count; ++i) {
    const auto& hit = _results[i];
    if (irs::doc_limits::valid(hit.doc)) {
      absl::FPrintF(stderr, "doc=%u segment=%u score=%.6f\n", hit.doc,
                    hit.segment_idx, hit.score);
    }
  }
}

irs::Filter::ptr Executor::ParseFilter(std::string_view str, bool scored) {
  auto root = std::make_unique<irs::BooleanFilter>();
  irs::ParserContext context{*root, kTextFieldId, irs::StringLayout::kStrings,
                             *_tokenizer};
  if (!irs::ParseQuery(context, str)) {
    absl::FPrintF(stderr, "parse error: %s: %s\n", context.error_message, str);
    return {};
  }
  if (!root->Valid()) {
    return {};
  }
  irs::Filter::ptr filter = std::move(root);
  irs::Optimize(filter, {.scored = scored});
  return filter;
}

}  // namespace bench
