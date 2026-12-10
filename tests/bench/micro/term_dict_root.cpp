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
#include <absl/strings/str_cat.h>
#include <benchmark/benchmark.h>

#include <cstdlib>
#include <duckdb/common/file_system.hpp>
#include <filesystem>
#include <fstream>
#include <iresearch/formats/flush_state.hpp>
#include <iresearch/formats/index/field_writer.hpp>
#include <iresearch/formats/index/index_meta.hpp>
#include <iresearch/formats/index/index_writer.hpp>
#include <iresearch/formats/index/term_dict_reader.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/utils/conjunction_acceptor.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/levenshtein_acceptor.hpp>
#include <iresearch/utils/levenshtein_default_pdp.hpp>
#include <iresearch/utils/regexp_acceptor.hpp>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "test_alloc.hpp"

namespace {

using irs::bstring;
using irs::bytes_view;

constexpr size_t kBatchSizes[] = {16, 256, 4096};
constexpr std::string_view kBatchKinds[] = {"sorted", "unsorted", "miss",
                                            "dense"};

std::vector<bstring> ReadRecords(const std::filesystem::path& path) {
  std::ifstream in{path, std::ios::binary};
  std::vector<bstring> records;
  uint32_t len = 0;
  while (in.read(reinterpret_cast<char*>(&len), sizeof(len))) {
    bstring& record = records.emplace_back(len, irs::byte_type{0});
    in.read(reinterpret_cast<char*>(record.data()), len);
  }
  return records;
}

std::vector<bytes_view> Views(const std::vector<bstring>& records) {
  return {records.begin(), records.end()};
}

using irs::term_dict::Probe;

struct PaddedRecords {
  std::vector<bstring> keys;
  std::vector<Probe> probes;
};

PaddedRecords Pad(const std::vector<bstring>& records) {
  PaddedRecords padded;
  padded.keys.reserve(records.size());
  padded.probes.reserve(records.size());
  for (const auto& record : records) {
    auto& key = padded.keys.emplace_back(record);
    key.append(irs::term_dict::kKeyPad, irs::byte_type{0});
    padded.probes.push_back({key.data(), record.size()});
  }
  return padded;
}

class KeysIterator : public irs::TermOnlyIterator {
 public:
  explicit KeysIterator(std::span<const bstring> keys) noexcept : _keys{keys} {}

  bytes_view value() const noexcept final { return _keys[_next - 1]; }
  bool next() final { return _next++ < _keys.size(); }
  irs::TermPostings& postings(irs::IndexFeatures) final {
    return irs::TermPostings::empty();
  }
  irs::Attribute* GetMutable(irs::TypeInfo::type_id) noexcept final {
    return nullptr;
  }

  size_t NextTermsWithPostings(std::span<bytes_view> terms,
                               std::span<irs::PostingRows> postings,
                               irs::IndexFeatures) final {
    const size_t n = std::min(
      {terms.size(), postings.size(), _docs.size(), _keys.size() - _next});
    for (size_t i = 0; i != n; ++i, ++_next) {
      _docs[i] = static_cast<uint32_t>(_next + irs::doc_limits::min());
      terms[i] = _keys[_next];
      postings[i] = {.span = {.docs = &_docs[i], .count = 1}};
    }
    return n;
  }

 private:
  std::span<const bstring> _keys;
  std::array<uint32_t, 128> _docs{};
  size_t _next = 0;
};

class KeysReader final : public irs::BasicTermReader {
 public:
  explicit KeysReader(std::span<const bstring> keys) noexcept
    : _keys{keys}, _it{keys} {
    const auto width = keys.front().size();
    key_width = absl::c_all_of(
                  keys, [&](const bstring& key) { return key.size() == width; })
                  ? static_cast<uint32_t>(width)
                  : 0;
  }

  irs::TermOnlyIterator& iterator() const final { return _it; }
  irs::field_id id() const final { return 1; }
  irs::FieldProperties properties() const final { return {}; }

  void SampleTerms(
    uint64_t bytes,
    absl::FunctionRef<void(std::span<const bytes_view>)> visit) const final {
    constexpr size_t kRun = 16;
    uint64_t total = 0;
    for (const auto& key : _keys) {
      total += key.size();
    }
    if (total == 0) {
      return;
    }
    const uint64_t runs =
      std::max<uint64_t>(1, bytes * _keys.size() / total / kRun);
    const size_t stride = std::max<size_t>(kRun, _keys.size() / runs);
    std::array<bytes_view, kRun> run;
    for (size_t i = 0; i < _keys.size(); i += stride) {
      const size_t n = std::min(kRun, _keys.size() - i);
      for (size_t j = 0; j != n; ++j) {
        run[j] = _keys[i + j];
      }
      visit({run.data(), n});
    }
  }

 private:
  std::span<const bstring> _keys;
  mutable KeysIterator _it;
};

struct Data {
  std::string base;
  std::vector<bstring> keys;
  std::vector<bstring> hit;
  std::vector<bstring> miss;
  std::vector<bstring> seek;
  std::vector<bstring> batches[std::size(kBatchKinds)][std::size(kBatchSizes)];
  std::string root;
  duckdb::MemoryStream meta;
  irs::SegmentFiles files;
  irs::HnswBases hnsw{TestAccount()};
  std::unique_ptr<irs::SegmentReader> fields;
  const irs::TermReader* field = nullptr;
  std::string error;
};

constexpr uint64_t kSegment = 1;

std::filesystem::path KeysDir() {
  const char* dir = std::getenv("TERM_DICT_ROOT_KEYS");
  return dir ? std::filesystem::path{dir} : std::filesystem::path{};
}

void Write(Data& data) {
  const auto path =
    std::filesystem::temp_directory_path() / "serenedb-bench-term-dict-root";
  std::filesystem::remove_all(path);
  std::filesystem::create_directories(path);
  data.root = path.string();
  irs::LocalBudget budget{TestAccount()};
  auto& db = irs::DuckDBEngine::Instance().instance();
  auto& fs = duckdb::FileSystem::GetFileSystem(db);
  irs::FileTracker tracker{fs, data.root, irs::FileName(kSegment)};
  irs::FlushState state{
    .tracker = tracker,
    .doc_count = data.keys.size(),
    .alloc = irs::TrackedAllocator<>{budget},
  };
  irs::IndexWriter idx{tracker, state.alloc};
  irs::term_dict::FieldWriter writer{false, state.alloc};
  state.index = &idx;
  writer.prepare(state, 1);
  writer.write(irs::StringLayout::kStrings, KeysReader{data.keys});
  writer.end();
  const auto index = idx.Commit({}, {});
  auto buffers = irs::DuckAllocator(state.alloc);
  data.meta = irs::WriteSegment(
    tracker,
    [&](duckdb::BinarySerializer& out) {
      irs::WriteSegmentIndex(out, index.meta);
    },
    state.alloc, buffers);
  data.files = tracker.Written(kSegment);
}

void Open(Data& data) {
  auto& db = irs::DuckDBEngine::Instance().instance();
  auto& fs = duckdb::FileSystem::GetFileSystem(db);
  auto meta = irs::ParseSegmentBody(
    db, data.files, irs::format_utils::View(data.meta), TestAlloc());
  data.fields = std::make_unique<irs::SegmentReader>(
    TestAlloc(), db, fs, data.root, data.files, std::move(meta), data.hnsw);
  data.field = data.fields->Fields(1).front();
}

std::unique_ptr<Data> gData;

const Data& Load(const std::string& base) {
  if (gData && gData->base == base) {
    return *gData;
  }
  gData.reset();
  auto data = std::make_unique<Data>();
  data->base = base;
  const auto file = [&](std::string_view set) {
    return KeysDir() / absl::StrCat(base, ".", set);
  };
  data->keys = ReadRecords(file("keys"));
  data->hit = ReadRecords(file("hit"));
  data->miss = ReadRecords(file("miss"));
  data->seek = ReadRecords(file("seek"));
  for (size_t k = 0; k != std::size(kBatchKinds); ++k) {
    for (size_t s = 0; s != std::size(kBatchSizes); ++s) {
      data->batches[k][s] = ReadRecords(
        file(absl::StrCat("batch_", kBatchKinds[k], "_", kBatchSizes[s])));
    }
  }
  if (data->keys.empty()) {
    data->error = absl::StrCat("no keys for ", base);
  } else {
    Write(*data);
    Open(*data);
  }
  gData = std::move(data);
  return *gData;
}

void OpenSegment(benchmark::State& state, const std::string& base) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  auto& db = irs::DuckDBEngine::Instance().instance();
  auto& fs = duckdb::FileSystem::GetFileSystem(db);
  irs::HnswBases hnsw{TestAccount()};
  for (auto _ : state) {
    auto meta = irs::ReadSegment(db, fs, data.root, data.files, TestAlloc());
    irs::SegmentReader fields{TestAlloc(),     db,  fs, data.root, data.files,
                              std::move(meta), hnsw};
    benchmark::DoNotOptimize(fields.Fields(1).front());
  }
}

void Locate(benchmark::State& state, const std::string& base, bool hit) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  const auto& field =
    static_cast<const irs::term_dict::TermReaderImpl&>(*data.field);
  std::vector<bstring> keys;
  for (const auto& record : hit ? data.hit : data.miss) {
    auto& key = keys.emplace_back(field.KeyPrefix());
    key.append(record);
  }
  const auto padded = Pad(keys);
  for (auto _ : state) {
    size_t sum = 0;
    for (const auto probe : padded.probes) {
      sum += field.Index().BlockOf(probe);
    }
    benchmark::DoNotOptimize(sum);
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * padded.probes.size()));
  state.counters["bytes"] = static_cast<double>(field.Index().MemoryBytes());
  state.counters["blocks"] = static_cast<double>(field.Blocks());
  state.counters["ns_per_probe"] = benchmark::Counter(
    static_cast<double>(state.iterations() * padded.probes.size()),
    benchmark::Counter::kIsRate | benchmark::Counter::kInvert);
}

void Lookup(benchmark::State& state, const std::string& base, bool hit) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  const auto views = Views(hit ? data.hit : data.miss);
  for (auto _ : state) {
    uint64_t sum = 0;
    for (const auto key : views) {
      sum += data.field->Lookup(key).docs_count;
    }
    benchmark::DoNotOptimize(sum);
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * views.size()));
  state.counters["ns_per_probe"] = benchmark::Counter(
    static_cast<double>(state.iterations() * views.size()),
    benchmark::Counter::kIsRate | benchmark::Counter::kInvert);
}

void LookupBatch(benchmark::State& state, const std::string& base, size_t kind,
                 size_t size) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  const auto views = Views(data.batches[kind][size]);
  for (auto _ : state) {
    uint64_t sum = 0;
    data.field->LookupBatch(
      views.size(), [&](size_t i) { return views[i]; },
      [&](size_t, const irs::PostingMeta& meta) { sum += meta.docs_count; });
    benchmark::DoNotOptimize(sum);
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * views.size()));
  state.counters["ns_per_probe"] = benchmark::Counter(
    static_cast<double>(state.iterations() * views.size()),
    benchmark::Counter::kIsRate | benchmark::Counter::kInvert);
}

void Seek(benchmark::State& state, const std::string& base) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  const auto views = Views(data.seek);
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  auto it = data.field->iterator(arena);
  for (auto _ : state) {
    size_t sum = 0;
    for (const auto key : views) {
      sum += static_cast<size_t>(it->seek_ge(key));
    }
    benchmark::DoNotOptimize(sum);
  }
  state.SetItemsProcessed(
    static_cast<int64_t>(state.iterations() * views.size()));
  state.counters["ns_per_probe"] = benchmark::Counter(
    static_cast<double>(state.iterations() * views.size()),
    benchmark::Counter::kIsRate | benchmark::Counter::kInvert);
}

bytes_view WordOf(bytes_view key) {
  constexpr size_t kMinWord = 5;
  constexpr size_t kMaxWord = 12;
  const auto lower = [&](size_t at) {
    return key[at] >= 'a' && key[at] <= 'z';
  };
  for (size_t begin = 0; begin != key.size();) {
    if (!lower(begin)) {
      ++begin;
      continue;
    }
    size_t end = begin;
    while (end != key.size() && lower(end)) {
      ++end;
    }
    if (end - begin >= kMinWord && end - begin <= kMaxWord) {
      return key.substr(begin, end - begin);
    }
    begin = end;
  }
  return {};
}

std::vector<bstring> TargetsOf(const Data& data) {
  constexpr size_t kTargets = 32;
  std::vector<bstring> targets;
  targets.emplace_back(
    irs::ViewCast<irs::byte_type>(std::string_view{"election"}));
  const size_t step = std::max<size_t>(1, data.keys.size() / (8 * kTargets));
  for (size_t i = 0; i < data.keys.size() && targets.size() != kTargets;
       i += step) {
    if (const auto word = WordOf(data.keys[i]);
        !word.empty() && absl::c_find(targets, word) == targets.end()) {
      targets.emplace_back(word);
    }
  }
  return targets;
}

void ReportWalks(benchmark::State& state, size_t terms, size_t per_iteration) {
  benchmark::DoNotOptimize(terms);
  const auto walks = static_cast<double>(state.iterations() * per_iteration);
  state.counters["terms_per_walk"] = static_cast<double>(terms) / walks;
  state.counters["us_per_walk"] = benchmark::Counter(
    walks / 1e6, benchmark::Counter::kIsRate | benchmark::Counter::kInvert);
}

void Patterns(benchmark::State& state, const std::string& base) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  std::vector<std::unique_ptr<const irs::RegexpAcceptor>> acceptors;
  for (const auto& target : TargetsOf(data)) {
    const auto word = irs::ViewCast<char>(bytes_view{target});
    acceptors.push_back(std::make_unique<const irs::RegexpAcceptor>(
      TestAccount(),
      irs::ViewCast<irs::byte_type>(std::string_view{
        absl::StrCat(word.substr(0, 1), ".", word.substr(2), ".*")})));
  }
  size_t terms = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    for (const auto& acceptor : acceptors) {
      auto it = data.field->iterator(*acceptor, arena);
      while (it->next()) {
        ++terms;
      }
      arena.Rewind();
    }
  }
  ReportWalks(state, terms, acceptors.size());
}

std::vector<bstring> TyposOf(const Data& data) {
  constexpr size_t kTargets = 32;
  std::vector<bstring> targets;
  std::mt19937 rng{11};
  while (targets.size() != kTargets) {
    bstring key = data.keys[rng() % data.keys.size()];
    if (key.size() < 4 || key.size() > 48) {
      continue;
    }
    const size_t at = rng() % key.size();
    if (key[at] >= 0x80) {
      continue;
    }
    key[at] = static_cast<irs::byte_type>('a' + rng() % 26);
    targets.push_back(std::move(key));
  }
  return targets;
}

void Fuzzy(benchmark::State& state, const std::string& base, uint8_t distance,
           bool typos) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  const auto targets = typos ? TyposOf(data) : TargetsOf(data);
  state.counters["targets"] = static_cast<double>(targets.size());
  const auto& description = irs::DefaultPDP(distance, false);
  std::vector<std::shared_ptr<const irs::BasicLevenshteinAcceptor<false>>>
    fuzzy;
  std::vector<std::shared_ptr<const irs::FuzzyConjunction>> dfas;
  for (const auto& target : targets) {
    fuzzy.push_back(
      std::make_shared<const irs::BasicLevenshteinAcceptor<false>>(
        TestAccount(), description, bytes_view{}, target));
    dfas.push_back(
      irs::FuzzyConjunctionOf<irs::BasicLevenshteinAcceptor<false>>::Make(
        TestAccount(), fuzzy.back()));
  }
  size_t terms = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    for (size_t i = 0; i != targets.size(); ++i) {
      {
        auto it = dfas[i] ? data.field->iterator(*dfas[i], arena)
                          : data.field->iterator(*fuzzy[i], arena);
        while (it->next()) {
          ++terms;
        }
      }
      arena.Rewind();
    }
  }
  ReportWalks(state, terms, targets.size());
}

constexpr std::string_view kInfixes[] = {"%ild%", "%onp%", "%ion%", "%elect%"};
constexpr std::string_view kSuffixes[] = {"%tion", "%nsis", "%ment", "%ly"};

void Wildcards(benchmark::State& state, const std::string& base,
               std::span<const std::string_view> patterns) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  std::vector<std::unique_ptr<const irs::RegexpAcceptor>> acceptors;
  for (const auto pattern : patterns) {
    acceptors.push_back(std::make_unique<const irs::RegexpAcceptor>(
      TestAccount(), irs::RegexpAcceptor::WildcardTag{},
      irs::ViewCast<irs::byte_type>(pattern)));
  }
  size_t terms = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    for (const auto& acceptor : acceptors) {
      auto it = data.field->iterator(*acceptor, arena);
      while (it->next()) {
        ++terms;
      }
      arena.Rewind();
    }
  }
  ReportWalks(state, terms, acceptors.size());
}

template<typename A>
bool MatchesTerm(const A& a, bytes_view term) {
  auto state = a.Start();
  for (const auto c : term) {
    state = a.Step(state, c);
    if (!A::Alive(state)) {
      return false;
    }
  }
  typename A::PayloadType payload{};
  if constexpr (A::kMayBeUnknown) {
    if (A::Unknown(state)) {
      if constexpr (A::kHasPayload) {
        return a.Matches(term, payload);
      } else {
        return a.Matches(term);
      }
    }
  }
  return a.Accept(state, payload);
}

template<typename A>
std::string CheckWalk(const Data& data, const A& a, size_t& terms) {
  std::vector<bstring> want;
  for (const auto& key : data.keys) {
    if (MatchesTerm(a, key)) {
      want.push_back(key);
    }
  }
  std::vector<bstring> got;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto it = data.field->iterator(a, arena); it->next();) {
    got.emplace_back(it->value());
  }
  terms += got.size();
  if (got != want) {
    size_t at = 0;
    while (at != got.size() && at != want.size() && got[at] == want[at]) {
      ++at;
    }
    return absl::StrCat(
      "walk got ", got.size(), " want ", want.size(), " first diff at ", at,
      " got '", at < got.size() ? irs::ViewCast<char>(bytes_view{got[at]}) : "",
      "' want '",
      at < want.size() ? irs::ViewCast<char>(bytes_view{want[at]}) : "", "'");
  }
  const size_t step = std::max<size_t>(1, data.keys.size() / 16);
  for (size_t i = 0; i < data.keys.size(); i += step) {
    const bytes_view key = data.keys[i];
    const auto bound = absl::c_lower_bound(
      want, key,
      [](const bstring& lhs, bytes_view rhs) { return bytes_view{lhs} < rhs; });
    irs::ArenaAllocator seek_arena{TestAlloc().Budget()};
    auto it = data.field->iterator(a, seek_arena);
    const auto result = it->seek_ge(key);
    const bool end = result == irs::SeekResult::End;
    if (end != (bound == want.end()) ||
        (!end && it->value() != bytes_view{*bound})) {
      return absl::StrCat(
        "seek_ge at key ", i, " got ",
        end ? "end" : irs::ViewCast<char>(it->value()), " want ",
        bound == want.end() ? "end" : irs::ViewCast<char>(bytes_view{*bound}));
    }
    std::vector<bstring> rest;
    if (!end) {
      rest.emplace_back(it->value());
      while (rest.size() != 4 && it->next()) {
        rest.emplace_back(it->value());
      }
    }
    for (size_t j = 0; j != rest.size(); ++j) {
      if (bound + j == want.end() || rest[j] != *(bound + j)) {
        return absl::StrCat("next after seek_ge at key ", i, " step ", j);
      }
    }
  }
  return {};
}

void WalkCheck(benchmark::State& state, const std::string& base) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  constexpr size_t kChecked = 4;
  std::vector<std::unique_ptr<const irs::RegexpAcceptor>> regexps;
  for (const auto& target : TargetsOf(data)) {
    if (regexps.size() == kChecked) {
      break;
    }
    const auto word = irs::ViewCast<char>(bytes_view{target});
    regexps.push_back(std::make_unique<const irs::RegexpAcceptor>(
      TestAccount(),
      irs::ViewCast<irs::byte_type>(std::string_view{
        absl::StrCat(word.substr(0, 1), ".", word.substr(2), ".*")})));
  }
  for (const auto pattern : kInfixes) {
    regexps.push_back(std::make_unique<const irs::RegexpAcceptor>(
      TestAccount(), irs::RegexpAcceptor::WildcardTag{},
      irs::ViewCast<irs::byte_type>(pattern)));
  }
  for (const auto pattern : kSuffixes) {
    regexps.push_back(std::make_unique<const irs::RegexpAcceptor>(
      TestAccount(), irs::RegexpAcceptor::WildcardTag{},
      irs::ViewCast<irs::byte_type>(pattern)));
  }
  std::vector<std::shared_ptr<const irs::BasicLevenshteinAcceptor<false>>>
    fuzzy;
  std::vector<std::shared_ptr<const irs::FuzzyConjunction>> dfas;
  for (const bool typos : {false, true}) {
    for (const uint8_t distance : {1, 2}) {
      const auto targets = typos ? TyposOf(data) : TargetsOf(data);
      const auto& description = irs::DefaultPDP(distance, false);
      for (size_t i = 0; i != std::min(kChecked, targets.size()); ++i) {
        fuzzy.push_back(
          std::make_shared<const irs::BasicLevenshteinAcceptor<false>>(
            TestAccount(), description, bytes_view{}, targets[i]));
        dfas.push_back(
          irs::FuzzyConjunctionOf<irs::BasicLevenshteinAcceptor<false>>::Make(
            TestAccount(), fuzzy.back()));
      }
    }
  }
  size_t terms = 0;
  size_t walks = 0;
  for (auto _ : state) {
    for (const auto& regexp : regexps) {
      ++walks;
      if (auto error = CheckWalk(data, *regexp, terms); !error.empty()) {
        state.SkipWithError(absl::StrCat("regexp ", walks, ": ", error));
        return;
      }
    }
    for (size_t i = 0; i != fuzzy.size(); ++i) {
      ++walks;
      auto error = CheckWalk(data, *fuzzy[i], terms);
      if (error.empty() && dfas[i]) {
        error = CheckWalk(data, *dfas[i], terms);
      }
      if (!error.empty()) {
        state.SkipWithError(absl::StrCat("fuzzy ", i, ": ", error));
        return;
      }
    }
  }
  state.counters["walks"] = static_cast<double>(walks);
  state.counters["terms"] = static_cast<double>(terms);
}

void LookupCheck(benchmark::State& state, const std::string& base) {
  const auto& data = Load(base);
  if (!data.error.empty()) {
    state.SkipWithError(data.error);
    return;
  }
  const auto& field = *data.field;
  size_t checked = 0;
  for (auto _ : state) {
    for (const auto& key : data.hit) {
      ++checked;
      if (field.Lookup(key).docs_count != 1) {
        state.SkipWithError(absl::StrCat("hit not found: ",
                                         irs::ViewCast<char>(bytes_view{key})));
        return;
      }
    }
    for (const auto& key : data.miss) {
      ++checked;
      if (field.Lookup(key).docs_count != 0) {
        state.SkipWithError(
          absl::StrCat("miss found: ", irs::ViewCast<char>(bytes_view{key})));
        return;
      }
    }
    irs::ArenaAllocator arena{TestAlloc().Budget()};
    auto it = field.iterator(arena);
    for (const auto& key : data.seek) {
      ++checked;
      const auto bound = absl::c_lower_bound(
        data.keys, bytes_view{key}, [](const bstring& lhs, bytes_view rhs) {
          return bytes_view{lhs} < rhs;
        });
      const auto result = it->seek_ge(key);
      const bool end = result == irs::SeekResult::End;
      if (end != (bound == data.keys.end()) ||
          (!end && it->value() != bytes_view{*bound})) {
        state.SkipWithError(absl::StrCat("seek_ge wrong for ",
                                         irs::ViewCast<char>(bytes_view{key})));
        return;
      }
    }
    for (const auto& kind : data.batches) {
      for (const auto& batch : kind) {
        if (batch.empty()) {
          continue;
        }
        std::vector<bytes_view> views{batch.begin(), batch.end()};
        absl::c_sort(views);
        std::vector<uint64_t> got(views.size());
        field.LookupBatch(
          views.size(), [&](size_t i) { return views[i]; },
          [&](size_t i, const irs::PostingMeta& meta) {
            got[i] = meta.docs_count;
          });
        for (size_t i = 0; i != views.size(); ++i) {
          ++checked;
          if (got[i] != field.Lookup(views[i]).docs_count) {
            state.SkipWithError(absl::StrCat("batch differs at ", i, ": ",
                                             irs::ViewCast<char>(views[i])));
            return;
          }
        }
      }
    }
  }
  state.counters["checked"] = static_cast<double>(checked);
}

std::vector<std::string> Bases() {
  std::vector<std::string> bases;
  const auto dir = KeysDir();
  if (dir.empty() || !std::filesystem::is_directory(dir)) {
    return bases;
  }
  for (const auto& entry : std::filesystem::directory_iterator{dir}) {
    const auto name = entry.path().filename().string();
    if (name.ends_with(".keys")) {
      bases.push_back(name.substr(0, name.size() - 5));
    }
  }
  absl::c_sort(bases);
  return bases;
}

int Main(int argc, char** argv) {
  auto& engine = irs::DuckDBEngine::Instance();
  engine.Initialize();
  absl::Cleanup shutdown = [&] {
    gData.reset();
    engine.Shutdown();
  };

  for (const auto& base : Bases()) {
    benchmark::RegisterBenchmark(
      absl::StrCat("lookup_hit/", base),
      [base](benchmark::State& state) { Lookup(state, base, true); });
    benchmark::RegisterBenchmark(
      absl::StrCat("lookup_miss/", base),
      [base](benchmark::State& state) { Lookup(state, base, false); });
    benchmark::RegisterBenchmark(
      absl::StrCat("seek/", base),
      [base](benchmark::State& state) { Seek(state, base); });
    for (size_t kind = 0; kind != std::size(kBatchKinds); ++kind) {
      if (kBatchKinds[kind] == "unsorted") {
        continue;
      }
      for (size_t size = 0; size != std::size(kBatchSizes); ++size) {
        benchmark::RegisterBenchmark(
          absl::StrCat("lookup_batch/", kBatchKinds[kind], "_",
                       kBatchSizes[size], "/", base),
          [base, kind, size](benchmark::State& state) {
            LookupBatch(state, base, kind, size);
          });
      }
    }
    for (const uint8_t distance : {1, 2}) {
      benchmark::RegisterBenchmark(absl::StrCat("fuzzy", distance, "/", base),
                                   [base, distance](benchmark::State& state) {
                                     Fuzzy(state, base, distance, false);
                                   });
    }
    benchmark::RegisterBenchmark(
      absl::StrCat("open/", base),
      [base](benchmark::State& state) { OpenSegment(state, base); });
    benchmark::RegisterBenchmark(
      absl::StrCat("typo1/", base),
      [base](benchmark::State& state) { Fuzzy(state, base, 1, true); });
    benchmark::RegisterBenchmark(
      absl::StrCat("pattern/", base),
      [base](benchmark::State& state) { Patterns(state, base); });
    benchmark::RegisterBenchmark(
      absl::StrCat("infix/", base),
      [base](benchmark::State& state) { Wildcards(state, base, kInfixes); });
    benchmark::RegisterBenchmark(
      absl::StrCat("suffix/", base),
      [base](benchmark::State& state) { Wildcards(state, base, kSuffixes); });
    benchmark::RegisterBenchmark(
      absl::StrCat("locate_hit/", base),
      [base](benchmark::State& state) { Locate(state, base, true); });
    benchmark::RegisterBenchmark(
      absl::StrCat("locate_miss/", base),
      [base](benchmark::State& state) { Locate(state, base, false); });
    benchmark::RegisterBenchmark(
      absl::StrCat("walk_check/", base),
      [base](benchmark::State& state) { WalkCheck(state, base); })
      ->Iterations(1);
    benchmark::RegisterBenchmark(
      absl::StrCat("lookup_check/", base),
      [base](benchmark::State& state) { LookupCheck(state, base); })
      ->Iterations(1);
  }
  benchmark::Initialize(&argc, argv);
  if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
    return 1;
  }
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  return 0;
}

[[maybe_unused]] const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);

}  // namespace
