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

#include <benchmark/benchmark.h>
#include <util/utf.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <iresearch/analysis/text/classify/block_masks.hpp>
#include <iresearch/analysis/text/segment/sentences.hpp>
#include <iresearch/analysis/text/words/split_by_non_alpha.hpp>
#include <iresearch/analysis/text/words/unicode.hpp>
#include <iresearch/icu/text/text_casing.hpp>
#include <iresearch/icu/text/text_normalizer.hpp>
#include <iresearch/utils/cpu_features.hpp>
#include <iresearch/utils/utf8_grapheme.hpp>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

using namespace irs::analysis;

constexpr size_t kCorpusBytes = 1u << 20;
constexpr size_t kDocumentBytes = 2048;
constexpr auto kForm = duckdb::text::NormalizationForm::NFC;

using Values = std::vector<std::string>;

std::string Encode(re2::Rune cp) {
  std::string out(re2::UTFmax, '\0');
  out.resize(re2::runetochar(out.data(), &cp));
  return out;
}

std::vector<std::string> Letters(
  std::initializer_list<std::pair<uint32_t, uint32_t>> ranges,
  std::initializer_list<std::string_view> extra = {}) {
  std::vector<std::string> out;
  for (const auto [lo, hi] : ranges) {
    for (uint32_t cp = lo; cp <= hi; ++cp) {
      out.push_back(Encode(cp));
    }
  }
  for (const auto piece : extra) {
    out.emplace_back(piece);
  }
  return out;
}

struct Script {
  std::string_view name;
  std::vector<std::string> letters;
  std::vector<std::string> separators;
};

std::vector<Script> MakeScripts() {
  return {
    {"ascii",
     Letters({{'a', 'z'}, {'a', 'z'}, {'A', 'Z'}}),
     {" ", " ", " ", " ", " ", ", ", ". ", "\n"}},
    {"latin",
     Letters({{'a', 'z'}, {'a', 'z'}, {0xC0, 0xD6}, {0xD8, 0xF6}, {0xF8, 0xFF}},
             {"e\xCC\x81", "u\xCC\x88", "a\xCC\x8A"}),
     {" ", " ", " ", " ", " ", ", ", ". ", "\n", "\xC2\xA0"}},
    {"cyrillic",
     Letters({{0x410, 0x44F}}),
     {" ", " ", " ", " ", " ", ", ", ". ", "\n", "\xC2\xA0"}},
    {"cjk",
     Letters({{0x4E00, 0x4FFF}, {0x3041, 0x3096}}),
     {"\xE3\x80\x81", "\xE3\x80\x82", "\xE3\x80\x80", "\n"}},
    {"emoji",
     Letters(
       {{'a', 'z'}},
       {"\xF0\x9F\x91\x8D\xF0\x9F\x8F\xBD", "\xF0\x9F\x87\xA9\xF0\x9F\x87\xAA",
        "\xF0\x9F\x91\xA8\xE2\x80\x8D\xF0\x9F\x91\xA9\xE2\x80\x8D\xF0\x9F"
        "\x91\xA7",
        "e\xCC\x81"}),
     {" ", " ", " ", ", ", ". ", "\n"}},
    {"devanagari",
     Letters({{0x900, 0x97F}}),
     {" ", " ", " ", "\xE0\xA5\xA4 ", "\n"}},
    {"hangul", Letters({{0xAC00, 0xD7A3}}), {" ", " ", " ", ". ", "\n"}},
  };
}

enum class Shape : uint8_t {
  Tokens,
  Phrases,
  Documents,
  Normalized,
};

constexpr std::string_view ShapeName(Shape shape) noexcept {
  switch (shape) {
    case Shape::Tokens:
      return "tokens";
    case Shape::Phrases:
      return "phrases";
    case Shape::Documents:
      return "documents";
    case Shape::Normalized:
      return "normalized";
  }
  return {};
}

struct Corpus {
  std::string_view name;
  Values tokens;
  Values phrases;
  Values documents;
  Values normalized;

  const Values& Get(Shape shape) const noexcept {
    switch (shape) {
      case Shape::Tokens:
        return tokens;
      case Shape::Phrases:
        return phrases;
      case Shape::Documents:
        return documents;
      case Shape::Normalized:
        return normalized;
    }
    return tokens;
  }
};

Corpus MakeCorpus(const Script& script) {
  std::mt19937_64 gen{0x5eed};
  Corpus corpus{.name = script.name};
  std::string phrase;
  std::string document;
  size_t phrase_words = 1 + gen() % 6;
  size_t total = 0;
  while (total < kCorpusBytes) {
    std::string token;
    const size_t len = 1 + gen() % 10;
    for (size_t i = 0; i < len; ++i) {
      token += script.letters[gen() % script.letters.size()];
    }
    const auto& separator = script.separators[gen() % script.separators.size()];
    phrase += token;
    document += token;
    corpus.tokens.push_back(std::move(token));
    if (--phrase_words == 0) {
      corpus.phrases.push_back(std::move(phrase));
      phrase.clear();
      phrase_words = 1 + gen() % 6;
    } else {
      phrase += separator;
    }
    document += separator;
    if (document.size() >= kDocumentBytes) {
      total += document.size();
      std::string normalized(
        duckdb::text::Normalizer::Utf8Bound(kForm, document.size()), '\0');
      normalized.resize(duckdb::text::Normalizer::Normalize(kForm, document,
                                                            normalized.data()));
      corpus.normalized.push_back(std::move(normalized));
      corpus.documents.push_back(std::move(document));
      document.clear();
    }
  }
  return corpus;
}

const std::vector<Corpus>& Corpora() {
  static const std::vector<Corpus> kCorpora = [] {
    std::vector<Corpus> out;
    for (const auto& script : MakeScripts()) {
      out.push_back(MakeCorpus(script));
    }
    return out;
  }();
  return kCorpora;
}

size_t MaxSize(const Values& values) noexcept {
  size_t out = 0;
  for (const auto& v : values) {
    out = std::max(out, v.size());
  }
  return out;
}

void SetBytes(benchmark::State& state, const Values& values) {
  size_t bytes = 0;
  for (const auto& v : values) {
    bytes += v.size();
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(bytes));
}

void BmNonSpaceRuns(benchmark::State& state, const Values& values) {
  size_t runs = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      words::ForEachNonSpaceRun<false>(
        reinterpret_cast<const irs::byte_type*>(v.data()), v.size(),
        [](size_t, classify::Block) {},
        [&](size_t begin, size_t end) { runs += begin + end; });
    }
  }
  benchmark::DoNotOptimize(runs);
  SetBytes(state, values);
}

#if defined(__x86_64__)
void BmNonSpaceRuns512(benchmark::State& state, const Values& values) {
  size_t runs = 0;
  auto on_block = [](size_t, classify::Block) {};
  auto on_run = [&](size_t begin, size_t end) { runs += begin + end; };
  for (auto _ : state) {
    for (const auto& v : values) {
      words::ForEachNonSpaceRunWide<false>(
        reinterpret_cast<const irs::byte_type*>(v.data()), v.size(), on_block,
        on_run);
    }
  }
  benchmark::DoNotOptimize(runs);
  SetBytes(state, values);
}

void BmAlnumRuns512(benchmark::State& state, const Values& values) {
  size_t runs = 0;
  auto on_run = [&](size_t begin, size_t end) { runs += begin + end; };
  for (auto _ : state) {
    for (const auto& v : values) {
      words::ForEachAlnumRunWide<false>(
        reinterpret_cast<const irs::byte_type*>(v.data()), v.size(), on_run);
    }
  }
  benchmark::DoNotOptimize(runs);
  SetBytes(state, values);
}
#endif

duckdb::string_t View(const std::string& v) noexcept {
  return {v.data(), static_cast<uint32_t>(v.size())};
}

void BmWords(benchmark::State& state, const Values& values) {
  size_t segments = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      words::ScanUnicode(View(v), [&](const words::Segment& seg) {
        segments += seg.begin + seg.end;
      });
    }
  }
  benchmark::DoNotOptimize(segments);
  SetBytes(state, values);
}

void BmWordsAscii(benchmark::State& state, const Values& values) {
  const bool ascii = std::ranges::all_of(values, [](const std::string& v) {
    return std::ranges::all_of(
      v, [](char c) { return static_cast<uint8_t>(c) < 0x80; });
  });
  if (!ascii) {
    state.SkipWithError("input is not ASCII");
    return;
  }
  size_t segments = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      words::ScanAscii(View(v), [&](const words::Segment& seg) {
        segments += seg.begin + seg.end;
      });
    }
  }
  benchmark::DoNotOptimize(segments);
  SetBytes(state, values);
}

void BmAlnumRuns(benchmark::State& state, const Values& values) {
  size_t runs = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      words::ForEachAlnumRun<false>(
        reinterpret_cast<const irs::byte_type*>(v.data()), v.size(),
        [&](size_t begin, size_t end) { runs += begin + end; });
    }
  }
  benchmark::DoNotOptimize(runs);
  SetBytes(state, values);
}

template<typename Scan>
void BmScan(benchmark::State& state, const Values& values, Scan scan) {
  size_t segments = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      scan(v.data(), v.size(),
           [&](size_t begin, size_t end) { segments += begin + end; });
    }
  }
  benchmark::DoNotOptimize(segments);
  SetBytes(state, values);
}

void BmGraphemes(benchmark::State& state, const Values& values) {
  BmScan(state, values, [](const char* data, size_t size, auto&& fn) {
    irs::utf8_utils::ForEachGrapheme(data, size, fn);
  });
}

void BmGraphemeCount(benchmark::State& state, const Values& values) {
  size_t count = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      count += irs::utf8_utils::CountGraphemes(v.data(), v.size());
    }
  }
  benchmark::DoNotOptimize(count);
  SetBytes(state, values);
}

void BmSentences(benchmark::State& state, const Values& values) {
  BmScan(state, values, [](const char* data, size_t size, auto&& fn) {
    segment::ForEachSentence(data, size, fn);
  });
}

void BmNewlines(benchmark::State& state, const Values& values) {
  BmScan(state, values, [](const char* data, size_t size, auto&& fn) {
    segment::ForEachNewline(data, size, fn);
  });
}

void BmFold(benchmark::State& state, const Values& values) {
  std::string out(duckdb::text::CaseMap::FoldBound(MaxSize(values)), '\0');
  bool expanded = false;
  for (auto _ : state) {
    for (const auto& v : values) {
      benchmark::DoNotOptimize(
        duckdb::text::CaseMap::Fold(v, out.data(), expanded));
    }
  }
  SetBytes(state, values);
}

void BmNorm(benchmark::State& state, const Values& values) {
  std::string out(duckdb::text::Normalizer::Utf8Bound(kForm, MaxSize(values)),
                  '\0');
  for (auto _ : state) {
    for (const auto& v : values) {
      benchmark::DoNotOptimize(
        duckdb::text::Normalizer::Normalize(kForm, v, out.data()));
    }
  }
  SetBytes(state, values);
}

void BmQuickCheck(benchmark::State& state, const Values& values) {
  size_t hits = 0;
  for (auto _ : state) {
    for (const auto& v : values) {
      hits += !duckdb::text::Normalizer::IsNormalized(kForm, v);
    }
  }
  benchmark::DoNotOptimize(hits);
  SetBytes(state, values);
}

enum class Isa : uint8_t {
  Any,
  Avx512,
};

bool Supported(Isa isa) noexcept {
#if defined(__x86_64__)
  if (isa == Isa::Avx512) {
    return irs::HasAvx512();
  }
#endif
  return isa == Isa::Any;
}

using Bench = void (*)(benchmark::State&, const Values&);

struct Kernel {
  std::string_view name;
  std::string_view variant;
  Bench bench;
  Isa isa;
  bool segmenter;
};

std::vector<Kernel> Kernels() {
  return {
    {"graphemes", "ours", BmGraphemes, Isa::Any, true},
    {"grapheme_count", "ours", BmGraphemeCount, Isa::Any, true},
    {"sentences", "ours", BmSentences, Isa::Any, true},
    {"newlines", "ours", BmNewlines, Isa::Any, true},
    {"whitespace", "ours", BmNonSpaceRuns, Isa::Any, true},
    {"alnum", "ours", BmAlnumRuns, Isa::Any, true},
    {"words", "ours", BmWords, Isa::Any, true},
    {"words", "ours_ascii", BmWordsAscii, Isa::Any, true},
#if defined(__x86_64__)
    {"whitespace", "ours512", BmNonSpaceRuns512, Isa::Avx512, true},
    {"alnum", "ours512", BmAlnumRuns512, Isa::Avx512, true},
#endif
    {"fold", "ours", BmFold, Isa::Any, false},
    {"norm", "ours", BmNorm, Isa::Any, false},
    {"quick_check", "ours", BmQuickCheck, Isa::Any, false},
  };
}

void BmKernel(benchmark::State& state, Kernel kernel, const Values* values) {
  if (!Supported(kernel.isa)) {
    state.SkipWithError("CPU lacks the instruction set of this variant");
    return;
  }
  kernel.bench(state, *values);
}

void Register() {
  constexpr Shape kSegmenterShapes[] = {Shape::Phrases, Shape::Documents};
  constexpr Shape kKernelShapes[] = {Shape::Tokens, Shape::Documents,
                                     Shape::Normalized};
  for (const auto& corpus : Corpora()) {
    for (const auto& kernel : Kernels()) {
      const std::span<const Shape> shapes =
        kernel.segmenter ? std::span<const Shape>{kSegmenterShapes}
                         : std::span<const Shape>{kKernelShapes};
      for (const auto shape : shapes) {
        benchmark::RegisterBenchmark(
          std::string{kernel.name} + "/" + std::string{kernel.variant} + "/" +
            std::string{corpus.name} + "_" + std::string{ShapeName(shape)},
          BmKernel, kernel, &corpus.Get(shape));
      }
    }
  }
}

}  // namespace

static int Main(int argc, char** argv) {
  Register();
  benchmark::Initialize(&argc, argv);
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
