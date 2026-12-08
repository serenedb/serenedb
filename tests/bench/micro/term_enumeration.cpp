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
#include <benchmark/benchmark.h>

#include <array>
#include <duckdb/common/file_system.hpp>
#include <filesystem>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/formats/term_reader.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/term_acceptor.hpp>
#include <iresearch/search/detail/term_iterator.hpp>
#include <iresearch/search/detail/term_predicate.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/filters/regexp_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/levenshtein_acceptor.hpp>
#include <iresearch/utils/levenshtein_utils.hpp>
#include <iresearch/utils/regexp_acceptor.hpp>
#include <iresearch/utils/regexp_utils.hpp>
#include <iresearch/utils/string.hpp>
#include <map>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/strings/str_format.h"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "test_alloc.hpp"

namespace {

constexpr irs::field_id kKwFieldId = 1;

struct KeywordField {
  irs::field_id Id() const noexcept { return id; }

  irs::analysis::Tokenizer& GetTokens() const { return stream; }

  std::string_view Value() const noexcept { return value; }

  irs::IndexFeatures GetIndexFeatures() const noexcept {
    return irs::IndexFeatures::Freq;
  }

  bool Write(duckdb::WriteStream&) const { return true; }

  irs::field_id id{irs::field_limits::invalid()};
  std::string_view value;
  mutable irs::KeywordTokenizer stream{TestAccount()};
};

inline irs::bytes_view AsBytes(std::string_view s) noexcept {
  return irs::ViewCast<irs::byte_type>(s);
}

std::string TermAt(size_t i) {
  return absl::StrFormat("%c%05x", 'a' + static_cast<char>(i % 26), i);
}

enum class Shape : uint8_t {
  Hex,
  Random,
  Url,
};

std::string RandomAlnum(std::mt19937_64& rng) {
  constexpr std::string_view kAlnum = "0123456789abcdefghijklmnopqrstuvwxyz";
  std::string term(6 + rng() % 5, '\0');
  for (auto& c : term) {
    c = kAlnum[rng() % kAlnum.size()];
  }
  return term;
}

std::vector<std::string> TermsOf(Shape shape, size_t num_terms) {
  std::vector<std::string> terms;
  terms.reserve(num_terms);
  std::mt19937_64 rng{42};
  for (size_t i = 0; i < num_terms; ++i) {
    switch (shape) {
      case Shape::Hex:
        terms.push_back(TermAt(i));
        break;
      case Shape::Random:
        terms.push_back(RandomAlnum(rng));
        break;
      case Shape::Url:
        terms.push_back(absl::StrFormat("https://www.site%d.com/%s",
                                        rng() % 2000, RandomAlnum(rng)));
        break;
    }
  }
  return terms;
}

struct CachedIndex {
  std::filesystem::path path;
  tests::Reader reader;
  std::vector<std::string> terms;
};

std::array<std::map<size_t, CachedIndex>, 3>& Indexes() {
  static std::array<std::map<size_t, CachedIndex>, 3> indexes;
  return indexes;
}

const CachedIndex& IndexOf(size_t num_terms, Shape shape = Shape::Hex) {
  auto [it, added] =
    Indexes()[static_cast<size_t>(shape)].try_emplace(num_terms);
  auto& cached = it->second;
  if (!added) {
    return cached;
  }

  cached.path = std::filesystem::temp_directory_path() /
                absl::StrFormat("serenedb-bench-term-enum-%d-%d", num_terms,
                                static_cast<int>(shape));
  std::filesystem::remove_all(cached.path);
  std::filesystem::create_directories(cached.path);
  auto* db = &irs::DuckDBEngine::Instance().instance();
  auto& fs = duckdb::FileSystem::GetFileSystem(*db);
  const auto root = cached.path.string();
  tests::IndexDir dir{*db, fs, root};

  cached.terms = TermsOf(shape, num_terms);

  tests::IndexOptions writer_opts;
  writer_opts.fields =
    tests::FieldOptions([](irs::field_id) -> irs::ColumnOptions { return {}; });
  auto writer = dir.Session(std::move(writer_opts));

  KeywordField field{.id = kKwFieldId};
  {
    auto& trx = writer;
    for (const auto& term : cached.terms) {
      field.value = term;
      auto doc = trx.Insert();
      tests::InsertField(doc, field);
    }
  }
  dir.Commit(writer);

  cached.reader = dir.Read();
  return cached;
}

const irs::TermReader& FieldOf(const CachedIndex& index) {
  const auto* field = index.reader[0].Field(kKwFieldId);
  SDB_ASSERT(field);
  return *field;
}

template<typename Acceptor>
size_t DrainAcceptor(const irs::TermReader& field, const Acceptor& acceptor) {
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  auto it = field.iterator(acceptor, arena);
  size_t n = 0;
  while (it->next()) {
    benchmark::DoNotOptimize(it->value().data());
    ++n;
  }
  return n;
}

size_t DrainSource(const irs::TermReader& field,
                   const irs::TermAcceptorSource& source) {
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  auto it = source.Iterator(field, arena);
  size_t n = 0;
  while (it->next()) {
    benchmark::DoNotOptimize(it->value().data());
    ++n;
  }
  return n;
}

size_t DrainIterator(irs::TermIterator& it) {
  size_t n = 0;
  while (it.next()) {
    benchmark::DoNotOptimize(it.value().data());
    ++n;
  }
  return n;
}

std::vector<std::string> SampleTerms(const CachedIndex& index, size_t count) {
  std::vector<std::string> sampled;
  sampled.reserve(count);
  const size_t step = index.terms.size() / count;
  for (size_t i = 0; i < count; ++i) {
    sampled.push_back(index.terms[i * step]);
  }
  return sampled;
}

void ReportTerms(benchmark::State& state, size_t produced) {
  state.counters["terms"] = benchmark::Counter(
    static_cast<double>(produced) / static_cast<double>(state.iterations()));
  state.SetItemsProcessed(static_cast<int64_t>(produced));
}

void ApplySizes(benchmark::internal::Benchmark* b) {
  b->Arg(10'000)->Arg(500'000)->Unit(benchmark::kMicrosecond);
}

irs::RegexpAcceptor WildcardAcceptorOf(std::string_view pattern) {
  return irs::RegexpAcceptor{TestAccount(), irs::RegexpAcceptor::WildcardTag{},
                             AsBytes(pattern)};
}

void ExactSeekRandomOnly(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto targets = SampleTerms(index, 1000);
  size_t i = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    const bool found = it->seek(AsBytes(targets[i++ % targets.size()]));
    benchmark::DoNotOptimize(found);
  }
  state.SetItemsProcessed(state.iterations());
}

void ExactSeekNormal(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto targets = SampleTerms(index, 1000);
  size_t i = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    const bool found = it->seek(AsBytes(targets[i++ % targets.size()]));
    benchmark::DoNotOptimize(found);
  }
  state.SetItemsProcessed(state.iterations());
}

void ExactAcceptorBuild(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto targets = SampleTerms(index, 1000);
  size_t i = 0;
  for (auto _ : state) {
    auto a = WildcardAcceptorOf(targets[i++ % targets.size()]);
    benchmark::DoNotOptimize(a.ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void ExactSourceBuild(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto targets = SampleTerms(index, 1000);
  size_t i = 0;
  for (auto _ : state) {
    auto source =
      irs::MakePatternSource(AsBytes(targets[i++ % targets.size()]),
                             irs::PatternKind::Wildcard, TestAccount());
    benchmark::DoNotOptimize(source->ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void ExactAcceptorWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto targets = SampleTerms(index, 1000);
  std::vector<std::unique_ptr<irs::RegexpAcceptor>> compiled;
  compiled.reserve(targets.size());
  for (const auto& t : targets) {
    compiled.emplace_back(std::make_unique<irs::RegexpAcceptor>(
      TestAccount(), irs::RegexpAcceptor::WildcardTag{}, AsBytes(t)));
  }
  size_t i = 0;
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, *compiled[i++ % compiled.size()]);
  }
  benchmark::DoNotOptimize(produced);
  state.SetItemsProcessed(state.iterations());
}

std::string PrefixOf(size_t len) {
  const std::string full = TermAt(0);
  return full.substr(0, len);
}

void PrefixSeekScan(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const std::string prefix = PrefixOf(static_cast<size_t>(state.range(1)));
  const auto target = AsBytes(prefix);
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    size_t n = 0;
    if (irs::SeekResult::End != it->seek_ge(target) &&
        it->value().starts_with(target)) {
      ++n;
      while (it->next() && it->value().starts_with(target)) {
        benchmark::DoNotOptimize(it->value().data());
        ++n;
      }
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void PrefixAcceptorBuild(benchmark::State& state) {
  const std::string pattern =
    PrefixOf(static_cast<size_t>(state.range(1))) + '%';
  for (auto _ : state) {
    auto a = WildcardAcceptorOf(pattern);
    benchmark::DoNotOptimize(a.ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void PrefixSourceBuild(benchmark::State& state) {
  const std::string pattern =
    PrefixOf(static_cast<size_t>(state.range(1))) + '%';
  for (auto _ : state) {
    auto source = irs::MakePatternSource(
      AsBytes(pattern), irs::PatternKind::Wildcard, TestAccount());
    benchmark::DoNotOptimize(source->ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void PrefixAcceptorWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const std::string pattern =
    PrefixOf(static_cast<size_t>(state.range(1))) + '%';
  const auto compiled = WildcardAcceptorOf(pattern);
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, compiled);
  }
  ReportTerms(state, produced);
}

void PrefixAcceptorWithBuild(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const std::string pattern =
    PrefixOf(static_cast<size_t>(state.range(1))) + '%';
  size_t produced = 0;
  for (auto _ : state) {
    const auto compiled = WildcardAcceptorOf(pattern);
    produced += DrainAcceptor(field, compiled);
  }
  ReportTerms(state, produced);
}

std::pair<std::string, std::string> RangeBoundsOf(int width) {
  return {std::string(1, 'b'), std::string(1, static_cast<char>('b' + width))};
}

void RangeSeekScan(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto [min, max] = RangeBoundsOf(static_cast<int>(state.range(1)));
  const auto min_bytes = AsBytes(min);
  const auto max_bytes = AsBytes(max);
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    size_t n = 0;
    if (irs::SeekResult::End != it->seek_ge(min_bytes)) {
      do {
        if (!(it->value() < max_bytes)) {
          break;
        }
        benchmark::DoNotOptimize(it->value().data());
        ++n;
      } while (it->next());
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void RangeBoundedWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto [min, max] = RangeBoundsOf(static_cast<int>(state.range(1)));
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    const auto predicate =
      irs::MakeTermPredicate(TestAccount(), irs::AcceptAllTerms{});
    irs::BoundedTermIterator it{arena, field.iterator(arena), AsBytes(min),
                                AsBytes(max), predicate.get()};
    size_t n = 0;
    while (it.next()) {
      benchmark::DoNotOptimize(it.value().data());
      ++n;
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void RangeIteratorScan(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto [min, max] = RangeBoundsOf(static_cast<int>(state.range(1)));
  irs::ByRange filter{TestAccount()};
  auto& range = filter.mutable_options()->range;
  range.min = AsBytes(min);
  range.min_type = irs::BoundType::Inclusive;
  range.max = AsBytes(max);
  range.max_type = irs::BoundType::Exclusive;
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = filter.CompileTermIterator(field, arena);
    produced += DrainIterator(*it);
  }
  ReportTerms(state, produced);
}

void InSeeks(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto candidates =
    SampleTerms(index, static_cast<size_t>(state.range(1)));
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    size_t n = 0;
    for (const auto& candidate : candidates) {
      if (it->seek(AsBytes(candidate))) {
        benchmark::DoNotOptimize(it->value().data());
        ++n;
      }
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

constexpr std::string_view kRegexpPattern = "a.*[02468ace]";

const irs::RegexpAcceptor& RegexpAcceptorFor() {
  static const irs::RegexpAcceptor kAcceptor{TestAccount(),
                                             AsBytes(kRegexpPattern)};
  return kAcceptor;
}

void RegexpAcceptorBuild(benchmark::State& state) {
  for (auto _ : state) {
    const irs::RegexpAcceptor a{TestAccount(), AsBytes(kRegexpPattern)};
    benchmark::DoNotOptimize(a.ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void RegexpAcceptorBuildScaling(benchmark::State& state) {
  const auto words = static_cast<size_t>(state.range(0));
  const bool contains = state.range(1) != 0;
  std::string pattern = contains ? ".*(" : "(";
  for (size_t i = 0; i != words; ++i) {
    absl::StrAppendFormat(&pattern, "%sw%dx", i == 0 ? "" : "|",
                          (i * 7919) % 100003);
  }
  pattern += contains ? ").*" : ")";
  for (auto _ : state) {
    const irs::RegexpAcceptor a{TestAccount(), AsBytes(pattern)};
    benchmark::DoNotOptimize(a.ok());
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(pattern.size()));
}

void RegexpSourceBuild(benchmark::State& state) {
  for (auto _ : state) {
    auto source = irs::MakePatternSource(
      AsBytes(kRegexpPattern), irs::PatternKind::RegexpPerl, TestAccount());
    benchmark::DoNotOptimize(source->ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void FuzzyWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(1)),
                              static_cast<Shape>(state.range(0)));
  const auto& field = FieldOf(index);
  auto targets = SampleTerms(index, 100);
  if (state.range(2) != 0) {
    for (auto& target : targets) {
      target[target.size() / 2] = 'X';
      target[target.size() / 2 + 1] = 'Y';
    }
  }
  const auto description =
    irs::MakeParametricDescription(1, true, TestAccount());
  std::vector<std::unique_ptr<irs::BasicLevenshteinAcceptor<false>>> compiled;
  compiled.reserve(targets.size());
  for (const auto& target : targets) {
    compiled.push_back(std::make_unique<irs::BasicLevenshteinAcceptor<false>>(
      TestAccount(), description, irs::bytes_view{}, AsBytes(target)));
  }
  size_t i = 0;
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, *compiled[i++ % compiled.size()]);
  }
  ReportTerms(state, produced);
}

void RegexpAcceptorWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, RegexpAcceptorFor());
  }
  ReportTerms(state, produced);
}

irs::TermAcceptorSource::ptr PrefixDriverSource() {
  return irs::MakePatternSource(AsBytes(PrefixOf(1) + '%'),
                                irs::PatternKind::Wildcard, TestAccount());
}

irs::TermBounds PrefixDriverBounds() {
  const auto prefix = PrefixOf(1);
  return irs::TermBounds{TestBytes(AsBytes(prefix)),
                         irs::UpperBoundOf(AsBytes(prefix), TestAccount())};
}

void FusedSourceBuild(benchmark::State& state) {
  for (auto _ : state) {
    auto source = irs::MakeConjunctionSource(
      PrefixDriverSource(), PrefixDriverBounds(),
      irs::CreateByRegexp(TestAccount(), kKwFieldId,
                          irs::StringLayout::kStrings, AsBytes(kRegexpPattern)),
      TestAccount());
    benchmark::DoNotOptimize(source->ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void FusedSourceWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto source = irs::MakeConjunctionSource(
    PrefixDriverSource(), PrefixDriverBounds(),
    irs::CreateByRegexp(TestAccount(), kKwFieldId, irs::StringLayout::kStrings,
                        AsBytes(kRegexpPattern)),
    TestAccount());
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainSource(field, *source);
  }
  ReportTerms(state, produced);
}

void FusedBoundsOnlyWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto source = irs::MakeConjunctionSource(
    nullptr, PrefixDriverBounds(),
    irs::CreateByRegexp(TestAccount(), kKwFieldId, irs::StringLayout::kStrings,
                        AsBytes(kRegexpPattern)),
    TestAccount());
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainSource(field, *source);
  }
  ReportTerms(state, produced);
}

void FusedDriverPlusPredicate(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const std::string prefix = PrefixOf(1);
  const auto target = AsBytes(prefix);
  const auto& predicate = RegexpAcceptorFor();
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    size_t n = 0;
    if (irs::SeekResult::End != it->seek_ge(target)) {
      do {
        if (!it->value().starts_with(target)) {
          break;
        }
        if (predicate.Matches(it->value())) {
          benchmark::DoNotOptimize(it->value().data());
          ++n;
        }
      } while (it->next());
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void FusedSeparateWalks(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto driver = WildcardAcceptorOf(PrefixOf(1) + '%');
  const auto& residual = RegexpAcceptorFor();
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    std::vector<irs::bstring> lhs;
    {
      auto it = field.iterator(driver, arena);
      while (it->next()) {
        lhs.emplace_back(it->value());
      }
    }
    size_t n = 0;
    {
      auto it = field.iterator(residual, arena);
      auto cursor = lhs.begin();
      while (it->next()) {
        const auto key = it->value();
        while (cursor != lhs.end() && irs::bytes_view{*cursor} < key) {
          ++cursor;
        }
        if (cursor != lhs.end() && irs::bytes_view{*cursor} == key) {
          benchmark::DoNotOptimize(key.data());
          ++n;
        }
      }
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void StepRunSelfLoop(benchmark::State& state) {
  static const irs::RegexpAcceptor kAny{TestAccount(),
                                        AsBytes(std::string_view{".*"})};
  const std::string run(static_cast<size_t>(state.range(0)), 'a');
  const auto* p = reinterpret_cast<const irs::byte_type*>(run.data());
  for (auto _ : state) {
    irs::RegexpAcceptor::State out{};
    const size_t consumed = kAny.StepRun(kAny.Start(), p, run.size(), out);
    benchmark::DoNotOptimize(consumed);
    benchmark::DoNotOptimize(out);
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(run.size()));
}

void StepPerByte(benchmark::State& state) {
  static const irs::RegexpAcceptor kAny{TestAccount(),
                                        AsBytes(std::string_view{".*"})};
  const std::string run(static_cast<size_t>(state.range(0)), 'a');
  const auto* p = reinterpret_cast<const irs::byte_type*>(run.data());
  for (auto _ : state) {
    auto s = kAny.Start();
    for (size_t i = 0; i != run.size(); ++i) {
      s = kAny.Step(s, p[i]);
    }
    benchmark::DoNotOptimize(s);
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(run.size()));
}

void FullWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    size_t n = 0;
    while (it->next()) {
      benchmark::DoNotOptimize(it->value().data());
      ++n;
    }
    produced += n;
  }
  state.SetItemsProcessed(static_cast<int64_t>(produced));
}

void FullWalkPredicate(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto& predicate = RegexpAcceptorFor();
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = field.iterator(arena);
    size_t n = 0;
    while (it->next()) {
      if (predicate.Matches(it->value())) {
        ++n;
      }
    }
    produced += n;
  }
  state.SetItemsProcessed(static_cast<int64_t>(produced));
}

void ExactIterator(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto targets = SampleTerms(index, 1000);
  irs::ByTerm filter{TestAccount()};
  size_t i = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    filter.mutable_options()->term = AsBytes(targets[i++ % targets.size()]);
    auto it = filter.CompileTermIterator(field, arena);
    benchmark::DoNotOptimize(DrainIterator(*it));
  }
  state.SetItemsProcessed(state.iterations());
}

void PrefixIteratorScan(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const std::string prefix = PrefixOf(static_cast<size_t>(state.range(1)));
  irs::ByPrefix prefix_filter{TestAccount()};
  prefix_filter.mutable_options()->term = AsBytes(prefix);
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    auto it = prefix_filter.CompileTermIterator(field, arena);
    produced += DrainIterator(*it);
  }
  ReportTerms(state, produced);
}

void FullWalkFilteredIterator(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto& predicate = RegexpAcceptorFor();
  size_t produced = 0;
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    arena.Rewind();
    irs::FilteredTermIterator it{
      field.iterator(arena),
      irs::MakeTermPredicate(TestAccount(), [&](irs::bytes_view term) {
        return predicate.Matches(term);
      })};
    produced += DrainIterator(it);
  }
  state.SetItemsProcessed(static_cast<int64_t>(produced));
}

std::vector<std::string> DisjointPrefixes(size_t n) {
  std::vector<std::string> prefixes;
  prefixes.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    prefixes.emplace_back(1, static_cast<char>('a' + 2 * i));
  }
  return prefixes;
}

std::vector<std::string> RegexpPatternsFor(size_t n) {
  std::vector<std::string> patterns;
  patterns.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    patterns.push_back(
      absl::StrFormat("%c.*[02468ace]", static_cast<char>('a' + 2 * i)));
  }
  return patterns;
}

std::vector<std::unique_ptr<irs::RegexpAcceptor>> RegexpAcceptorsFor(
  std::span<const std::string> patterns) {
  std::vector<std::unique_ptr<irs::RegexpAcceptor>> acceptors;
  acceptors.reserve(patterns.size());
  for (const auto& pattern : patterns) {
    acceptors.emplace_back(
      std::make_unique<irs::RegexpAcceptor>(TestAccount(), AsBytes(pattern)));
  }
  return acceptors;
}

std::string RegexUnionPattern(std::span<const std::string> patterns) {
  std::string rendered;
  for (const auto& pattern : patterns) {
    rendered += rendered.empty() ? "(?:" : "|(?:";
    rendered += pattern;
    rendered += ')';
  }
  return rendered;
}

std::vector<std::string> PrefixPatternsFor(size_t n) {
  std::vector<std::string> patterns;
  patterns.reserve(n);
  for (const auto& prefix : DisjointPrefixes(n)) {
    patterns.push_back(prefix + ".*");
  }
  return patterns;
}

void OrPrefixesSeparateSeekScans(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto prefixes = DisjointPrefixes(static_cast<size_t>(state.range(1)));
  size_t produced = 0;
  irs::ByPrefix prefix_filter{TestAccount()};
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  for (auto _ : state) {
    size_t n = 0;
    for (const auto& prefix : prefixes) {
      arena.Rewind();
      prefix_filter.mutable_options()->term = AsBytes(prefix);
      auto it = prefix_filter.CompileTermIterator(field, arena);
      n += DrainIterator(*it);
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void OrPrefixesUnionBuild(benchmark::State& state) {
  const auto pattern =
    RegexUnionPattern(PrefixPatternsFor(static_cast<size_t>(state.range(1))));
  for (auto _ : state) {
    const irs::RegexpAcceptor fused{TestAccount(), AsBytes(pattern)};
    benchmark::DoNotOptimize(fused.ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void OrPrefixesFusedWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const irs::RegexpAcceptor fused{
    TestAccount(), AsBytes(RegexUnionPattern(
                     PrefixPatternsFor(static_cast<size_t>(state.range(1)))))};
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, fused);
  }
  ReportTerms(state, produced);
}

void OrRegexpsSeparateWalks(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto children =
    RegexpAcceptorsFor(RegexpPatternsFor(static_cast<size_t>(state.range(1))));
  size_t produced = 0;
  for (auto _ : state) {
    size_t n = 0;
    for (const auto& child : children) {
      n += DrainAcceptor(field, *child);
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void OrRegexpsUnionBuild(benchmark::State& state) {
  const auto pattern =
    RegexUnionPattern(RegexpPatternsFor(static_cast<size_t>(state.range(1))));
  for (auto _ : state) {
    const irs::RegexpAcceptor fused{TestAccount(), AsBytes(pattern)};
    benchmark::DoNotOptimize(fused.ok());
  }
  state.SetItemsProcessed(state.iterations());
}

void OrRegexpsFusedWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const irs::RegexpAcceptor fused{
    TestAccount(), AsBytes(RegexUnionPattern(
                     RegexpPatternsFor(static_cast<size_t>(state.range(1)))))};
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, fused);
  }
  ReportTerms(state, produced);
}

std::vector<std::string> OverlappingRegexpPatterns() {
  return {"a.*[0-7]", "a.*[4-9abcdef]"};
}

void OrRegexpsOverlapSeparateWalks(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const auto children = RegexpAcceptorsFor(OverlappingRegexpPatterns());
  size_t produced = 0;
  for (auto _ : state) {
    size_t n = 0;
    for (const auto& child : children) {
      n += DrainAcceptor(field, *child);
    }
    produced += n;
  }
  ReportTerms(state, produced);
}

void OrRegexpsOverlapFusedWalk(benchmark::State& state) {
  const auto& index = IndexOf(static_cast<size_t>(state.range(0)));
  const auto& field = FieldOf(index);
  const irs::RegexpAcceptor fused{
    TestAccount(), AsBytes(RegexUnionPattern(OverlappingRegexpPatterns()))};
  size_t produced = 0;
  for (auto _ : state) {
    produced += DrainAcceptor(field, fused);
  }
  ReportTerms(state, produced);
}

BENCHMARK(ExactSeekRandomOnly)->Apply(ApplySizes);
BENCHMARK(ExactSeekNormal)->Apply(ApplySizes);
BENCHMARK(ExactAcceptorBuild)->Apply(ApplySizes);
BENCHMARK(ExactSourceBuild)->Apply(ApplySizes);
BENCHMARK(ExactAcceptorWalk)->Apply(ApplySizes);
BENCHMARK(ExactIterator)->Apply(ApplySizes);

BENCHMARK(PrefixSeekScan)
  ->ArgsProduct({{10'000, 500'000}, {1, 3}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(PrefixAcceptorBuild)
  ->ArgsProduct({{10'000}, {1, 3}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(PrefixSourceBuild)
  ->ArgsProduct({{10'000}, {1, 3}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(PrefixAcceptorWalk)
  ->ArgsProduct({{10'000, 500'000}, {1, 3}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(PrefixAcceptorWithBuild)
  ->ArgsProduct({{10'000, 500'000}, {1, 3}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(PrefixIteratorScan)
  ->ArgsProduct({{10'000, 500'000}, {1, 3}})
  ->Unit(benchmark::kMicrosecond);

BENCHMARK(RangeSeekScan)
  ->ArgsProduct({{10'000, 500'000}, {1, 4}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(RangeBoundedWalk)
  ->ArgsProduct({{10'000, 500'000}, {1, 4}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(RangeIteratorScan)
  ->ArgsProduct({{10'000, 500'000}, {1, 4}})
  ->Unit(benchmark::kMicrosecond);

BENCHMARK(InSeeks)
  ->ArgsProduct({{10'000, 500'000}, {10, 1000}})
  ->Unit(benchmark::kMicrosecond);

BENCHMARK(RegexpAcceptorBuild)->Unit(benchmark::kMicrosecond);
BENCHMARK(RegexpAcceptorBuildScaling)
  ->ArgsProduct({{64, 128, 256, 512, 1024, 2048}, {0, 1}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(RegexpSourceBuild)->Unit(benchmark::kMicrosecond);
BENCHMARK(RegexpAcceptorWalk)->Apply(ApplySizes);
BENCHMARK(FuzzyWalk)
  ->ArgsProduct({{static_cast<int64_t>(Shape::Random),
                  static_cast<int64_t>(Shape::Url)},
                 {500'000, 2'000'000},
                 {0, 1}})
  ->Unit(benchmark::kMicrosecond);

BENCHMARK(FusedSourceBuild)->Unit(benchmark::kMicrosecond);
BENCHMARK(FusedSourceWalk)->Apply(ApplySizes);
BENCHMARK(FusedBoundsOnlyWalk)->Apply(ApplySizes);
BENCHMARK(FusedDriverPlusPredicate)->Apply(ApplySizes);
BENCHMARK(FusedSeparateWalks)->Apply(ApplySizes);

BENCHMARK(StepRunSelfLoop)->Arg(8)->Arg(64)->Arg(1024);
BENCHMARK(StepPerByte)->Arg(8)->Arg(64)->Arg(1024);

BENCHMARK(FullWalk)->Apply(ApplySizes);
BENCHMARK(FullWalkPredicate)->Apply(ApplySizes);
BENCHMARK(FullWalkFilteredIterator)->Apply(ApplySizes);

BENCHMARK(OrPrefixesSeparateSeekScans)
  ->ArgsProduct({{10'000, 500'000}, {2, 4, 8}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(OrPrefixesUnionBuild)
  ->ArgsProduct({{10'000}, {2, 4, 8}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(OrPrefixesFusedWalk)
  ->ArgsProduct({{10'000, 500'000}, {2, 4, 8}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(OrRegexpsSeparateWalks)
  ->ArgsProduct({{10'000, 500'000}, {2, 4, 8}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(OrRegexpsUnionBuild)
  ->ArgsProduct({{10'000}, {2, 4, 8}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(OrRegexpsFusedWalk)
  ->ArgsProduct({{10'000, 500'000}, {2, 4, 8}})
  ->Unit(benchmark::kMicrosecond);
BENCHMARK(OrRegexpsOverlapSeparateWalks)->Apply(ApplySizes);
BENCHMARK(OrRegexpsOverlapFusedWalk)->Apply(ApplySizes);

}  // namespace

static int Main(int argc, char** argv) {
  irs::DuckDBEngine::Instance().Initialize();
  absl::Cleanup shutdown = [] {
    for (auto& indexes : Indexes()) {
      indexes.clear();
    }
    irs::DuckDBEngine::Instance().Shutdown();
  };

  benchmark::Initialize(&argc, argv);
  if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
    return 1;
  }
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
