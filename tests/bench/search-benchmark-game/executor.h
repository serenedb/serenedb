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

#pragma once

#include <absl/container/flat_hash_map.h>

#include <cstdio>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/docs/root.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "index_dir.hpp"

namespace bench {

inline constexpr std::string_view kSegmentListFile = "segments";

tests::Reader OpenIndex(duckdb::DatabaseInstance& db, duckdb::FileSystem& fs,
                        std::string_view root);

struct BenchConfig {
  std::string_view scorer = "bm25";
  std::string_view scorer_options = R"({})";
  std::string_view tokenizer = "text";
  std::string_view tokenizer_options = R"({})";
  size_t segment_mem_max = 1 << 28;
};

// What a query line asks for besides the documents themselves: a checksum
// over them, every one of them printed, or both -- and by default neither,
// which leaves only how many there were.
struct Report {
  bool hash = false;
  bool print = false;
};

// What a line asks of its query, spelled as `count`, `docs`, `hits` or
// `top_<N>`. A top-k reads `_count` as "do not prune, take the exact total",
// and anything that is not a bare count may end in `_hash` for a checksum
// over what it found and `_print` for all of it -- either, both, in either
// order. Anything else is `Unsupported`.
enum class Kind : uint8_t {
  Unsupported,
  Count,
  Docs,
  Hits,
  Top,
};

struct Command {
  Kind kind = Kind::Unsupported;
  Report report;
  // TODO: hits with prune?
  bool prune = true;  // top only: `_count` takes the exact total instead
  uint32_t k = 0;     // top only
};

static_assert(sizeof(Command) == 8);

Command ParseCommand(std::string_view name);

struct EmitResult {
  size_t count = 0;
  size_t hash = 0;
};

class Executor {
 public:
  explicit Executor(std::string_view path);
  explicit Executor(tests::Reader reader);

  size_t ExecuteTopK(size_t k, std::string_view query);
  size_t ExecuteTopKWithCount(size_t k, std::string_view query);
  size_t ExecuteCount(std::string_view query);
  size_t HashResults() const;
  size_t HashResultsWithCount(size_t count) const;
  void PrintResults() const;
  void SetSeeding(bool seeding) noexcept { _seeding = seeding; }

  // Where `Report::print` writes. The benchmark harness reads stderr; a test
  // that only asserts on the documents can point this at /dev/null.
  void SetPrintSink(std::FILE* out) noexcept { _print_out = out; }
  EmitResult ExecuteEmitDocs(std::string_view query, Report report = {});
  EmitResult ExecuteEmitHits(std::string_view query, Report report = {});

  const tests::Reader& GetReader() const { return _reader; }
  auto GetResults(this auto& self) {
    return std::span{self._results.data(), self._result_count};
  }

  irs::Filter::ptr ParseFilter(std::string_view str, bool scored);

 private:
  void ResetResults(size_t k) noexcept {
    _results.resize(k);
    std::memset(static_cast<void*>(_results.data()), 0,
                k * sizeof(_results[0]));
  }

  void LoadSeeds();
  irs::score_t SeedOf(size_t k, std::string_view query) const;
  void RecordSeed(size_t k, std::string_view query, size_t count) const;

  static constexpr irs::doc_id_t kEmitWindow = STANDARD_VECTOR_SIZE;

  absl::flat_hash_map<std::string, irs::score_t> _seeds;
  std::FILE* _seed_out = nullptr;
  bool _seeding = true;
  std::vector<irs::ScoreDoc> _results;
  std::FILE* _print_out = stderr;
  irs::SlackBuf<irs::doc_id_t, kEmitWindow, irs::doc_limits::kDocsSlack>
    _emit_docs;
  irs::SlackBuf<irs::score_t, kEmitWindow, irs::doc_limits::kScoresSlack>
    _emit_scores;
  size_t _result_count{0};
  irs::Scorer::ptr _scorer;
  irs::Scorer* _scorer_ptr{_scorer.get()};
  irs::analysis::Tokenizer::ptr _tokenizer;
  tests::Reader _reader;
};

}  // namespace bench
