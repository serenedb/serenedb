////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <functional>
#include <iresearch/analysis/delimited_tokenizer.hpp>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/analysis/numeric_terms.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/analysis/typed_tokenizer_impl.hpp>
#include <iresearch/utils/numeric_utils.hpp>
#include <iterator>
#include <random>
#include <span>
#include <vector>

#include "mock_tokenizer.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"
#include "token_sink_utils.hpp"

using namespace irs;
using namespace std::string_view_literals;

TEST(string_token_stream_tests, next_end) {
  const std::string str("QBVnCx4NCizekHA");
  KeywordTokenizer ts;

  {
    const auto tokens = tests::Analyze(ts, str);
    ASSERT_TRUE(tokens.has_value());
    ASSERT_EQ(1, tokens->size());
    ASSERT_EQ(str, (*tokens)[0].term);
    ASSERT_EQ(0, (*tokens)[0].offs_start);
    ASSERT_EQ(str.size(), (*tokens)[0].offs_end);
  }

  {
    const auto tokens = tests::Analyze(ts, str);
    ASSERT_TRUE(tokens.has_value());
    ASSERT_EQ(1, tokens->size());
    ASSERT_EQ(str, (*tokens)[0].term);
    ASSERT_EQ(0, (*tokens)[0].offs_start);
    ASSERT_EQ(str.size(), (*tokens)[0].offs_end);
  }
}

template<typename T>
void AssertNumericTerm(T value, std::string_view expected) {
  SCOPED_TRACE(testing::Message() << "value=" << value);
  irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
  ASSERT_EQ(irs::ViewCast<irs::byte_type>(expected),
            irs::numeric_utils::EncodeNumericTerm(buf, value));
}

TEST(numeric_terms_test, golden_terms) {
  AssertNumericTerm(int64_t{0}, "\x80\x00\x00\x00\x00\x00\x00\x00"sv);
  AssertNumericTerm(int64_t{42}, "\x80\x00\x00\x00\x00\x00\x00\x2A"sv);
  AssertNumericTerm(int64_t{-1}, "\x7F\xFF\xFF\xFF\xFF\xFF\xFF\xFF"sv);
  AssertNumericTerm(uint64_t{42}, "\x00\x00\x00\x00\x00\x00\x00\x2A"sv);
  AssertNumericTerm(int32_t{7}, "\x80\x00\x00\x07"sv);
  AssertNumericTerm(double{2.5}, "\xC0\x04\x00\x00\x00\x00\x00\x00"sv);
  AssertNumericTerm(float{1.5f}, "\xBF\xC0\x00\x00"sv);
}

template<typename T>
void AssertNumericBlockMatchesPerValue(std::span<const T> values) {
  auto batch = std::make_unique<irs::TokenBatch>();
  irs::AppendNumericTermsBlock(*batch, values);
  ASSERT_EQ(values.size(), batch->count);
  for (size_t i = 0; i != values.size(); ++i) {
    irs::byte_type buf[irs::numeric_utils::kNumericTermMaxSize];
    const auto& t = batch->terms[i];
    const irs::bytes_view term{
      reinterpret_cast<const irs::byte_type*>(t.GetData()),
      static_cast<size_t>(t.GetSize())};
    ASSERT_EQ(irs::numeric_utils::EncodeNumericTerm(buf, values[i]), term);
  }
}

TEST(numeric_terms_test, block_matches_per_value) {
  constexpr int64_t kI64[] = {0,
                              1,
                              -1,
                              4242424242,
                              -9876543210,
                              std::numeric_limits<int64_t>::min(),
                              std::numeric_limits<int64_t>::max()};
  AssertNumericBlockMatchesPerValue(std::span<const int64_t>{kI64});
  constexpr int32_t kI32[] = {0,
                              1,
                              -1,
                              42,
                              -123456,
                              std::numeric_limits<int32_t>::min(),
                              std::numeric_limits<int32_t>::max()};
  AssertNumericBlockMatchesPerValue(std::span<const int32_t>{kI32});
  constexpr double kF64[] = {0.,
                             1.,
                             -1.,
                             3.141592653589793,
                             std::numeric_limits<double>::max(),
                             std::numeric_limits<double>::lowest(),
                             std::numeric_limits<double>::infinity(),
                             -std::numeric_limits<double>::infinity()};
  AssertNumericBlockMatchesPerValue(std::span<const double>{kF64});
  constexpr float kF32[] = {0.f,
                            1.f,
                            -1.f,
                            3.14f,
                            std::numeric_limits<float>::max(),
                            std::numeric_limits<float>::lowest()};
  AssertNumericBlockMatchesPerValue(std::span<const float>{kF32});
}

TEST(string_token_stream_tests, native_batch_fill) {
  irs::KeywordTokenizer stream;
  const std::string long_value(64, 'x');

  for (const auto v :
       {std::string_view{"short"}, std::string_view{long_value}}) {
    size_t flushes = 0;
    const auto check = [&](irs::TokenBatch& batch, irs::DocRuns) {
      ++flushes;
      ASSERT_EQ(1, batch.count);
      const auto& t = batch.terms[0];
      ASSERT_EQ(v, std::string_view(t.GetData(), t.GetSize()));
      ASSERT_EQ(0, batch.offs_start[0]);
      ASSERT_EQ(v.size(), batch.offs_end[0]);
    };
    tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, check};
    ASSERT_TRUE(stream.Fill(tests::ToStringT(v), irs::doc_limits::kMin,
                            sink.writer, {sink.layout}));
    sink.writer.Finish();
    ASSERT_EQ(1, flushes);
  }
}

TEST(string_token_stream_tests, native_column_fill) {
  irs::KeywordTokenizer stream;
  ASSERT_TRUE(stream.Traits().unique);
  ASSERT_TRUE(stream.Traits().keyword);

  const std::string long_value(64, 'x');
  const duckdb::string_t values[] = {
    duckdb::string_t{"short", 5},
    duckdb::string_t{long_value.data(),
                     static_cast<uint32_t>(long_value.size())}};
  const irs::doc_id_t docs[] = {1, 5};

  duckdb::Vector vec{duckdb::LogicalType::VARCHAR};
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  slots[0] = values[0];
  slots[4] = values[1];
  auto& validity = duckdb::FlatVector::ValidityMutable(vec);
  for (duckdb::idx_t i = 1; i < 4; ++i) {
    validity.SetInvalid(i);
  }
  duckdb::UnifiedVectorFormat fmt;
  vec.ToUnifiedFormat(fmt);

  size_t flushes = 0;
  const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    ++flushes;
    ASSERT_EQ(2, runs.size());
    for (uint32_t i = 0; i < 2; ++i) {
      ASSERT_EQ(docs[i], runs[i].doc);
      ASSERT_EQ(1, runs[i].ntokens);
    }
    ASSERT_EQ(2, batch.count);
    for (uint32_t i = 0; i < 2; ++i) {
      const auto& t = batch.terms[i];
      ASSERT_EQ(std::string_view(values[i].GetData(), values[i].GetSize()),
                std::string_view(t.GetData(), t.GetSize()));
      ASSERT_EQ(0, batch.offs_start[i]);
      ASSERT_EQ(values[i].GetSize(), batch.offs_end[i]);
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, check};
  stream.Fill(fmt, 5, 1, sink.writer, {sink.layout});
  sink.writer.Finish();
  ASSERT_EQ(1, flushes);
}

TEST(string_token_stream_tests, native_column_fill_dictionary) {
  irs::KeywordTokenizer stream;

  duckdb::Vector vec{duckdb::LogicalType::VARCHAR};
  auto* slots = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  slots[0] = duckdb::string_t{"aa", 2};
  slots[1] = duckdb::string_t{"bb", 2};
  duckdb::SelectionVector sel{4};
  sel.set_index(0, 0);
  sel.set_index(1, 1);
  sel.set_index(2, 1);
  sel.set_index(3, 0);
  vec.Slice(sel, 4);
  duckdb::UnifiedVectorFormat fmt;
  vec.ToUnifiedFormat(fmt);

  const std::string_view expected[] = {"aa", "bb", "bb", "aa"};
  size_t flushes = 0;
  const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    ++flushes;
    ASSERT_EQ(4, runs.size());
    ASSERT_EQ(4, batch.count);
    for (uint32_t i = 0; i < 4; ++i) {
      ASSERT_EQ(7 + i, runs[i].doc);
      ASSERT_EQ(1, runs[i].ntokens);
      const auto& t = batch.terms[i];
      ASSERT_EQ(expected[i], std::string_view(t.GetData(), t.GetSize()));
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::Terms, check};
  stream.Fill(fmt, 4, 7, sink.writer, {sink.layout});
  sink.writer.Finish();
  ASSERT_EQ(1, flushes);
}

TEST(string_token_stream_tests, column_suspension) {
  constexpr size_t kCap = irs::TokenBatch::kCapacity;
  constexpr size_t kTotal = kCap + 7;

  std::vector<std::string> storage(kTotal);
  std::vector<duckdb::string_t> vals;
  for (size_t i = 0; i < kTotal; ++i) {
    storage[i] = "v" + std::to_string(i);
    vals.emplace_back(storage[i].data(),
                      static_cast<uint32_t>(storage[i].size()));
  }

  irs::KeywordTokenizer stream;
  size_t flushes = 0;
  size_t consumed = 0;
  const auto on_flush = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    ASSERT_EQ(batch.count, runs.size());
    for (uint32_t i = 0; i < batch.count; ++i) {
      ASSERT_EQ(consumed + i + 1, runs[i].doc);
      ASSERT_EQ(1, runs[i].ntokens);
    }
    if (batch.count == kCap) {
      ++flushes;
    } else {
      ASSERT_EQ(7, batch.count);
    }
    for (uint32_t i = 0; i < batch.count; ++i) {
      const auto& t = batch.terms[i];
      ASSERT_EQ(storage[consumed + i],
                std::string_view(t.GetData(), t.GetSize()));
    }
    consumed += batch.count;
  };
  tests::FnTokenSink sink{irs::TokenLayout::Terms, on_flush};
  tests::FillColumn(stream, vals, 1, sink.writer, sink.layout);
  sink.writer.Finish();
  ASSERT_EQ(1, flushes);
  ASSERT_EQ(kTotal, consumed);
}

namespace {

class BulkMockTokenizer final
  : public tests::MockTokenizer<BulkMockTokenizer,
                                irs::TokenTraits{.explicit_pos = true,
                                                 .offsets = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "bulk_mock_tokenizer";
  }

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view value{raw.GetData(), raw.GetSize()};
    const auto* base = reinterpret_cast<const irs::byte_type*>("x");
    sink.EmitK<Layout>(value.size(), base, base + 1,
                       [](size_t) { return irs::EmitKSlotPos{0, 1, 1}; });
    return true;
  }
};

constexpr uint32_t kMaskRows = 260;

using RowEvents = std::vector<int64_t>;

RowEvents PrefixOf(const RowEvents& events, size_t n) {
  return {events.begin(), events.begin() + std::min(n, events.size())};
}

template<typename Visit>
void CheckRowEvents(const RowEvents& expected, Visit&& visit) {
  for (const auto stop :
       {size_t{1}, size_t{2}, expected.size(), expected.size() + 1}) {
    RowEvents seen;
    const auto on_event = [&](int64_t event) {
      seen.push_back(event);
      return seen.size() != stop;
    };
    ASSERT_EQ(stop > expected.size() || stop == 0, visit(on_event));
    ASSERT_EQ(PrefixOf(expected, stop == 0 ? expected.size() : stop), seen);
  }
}

void CheckRowLoops(const duckdb::UnifiedVectorFormat& fmt, uint32_t base,
                   uint32_t count) {
  SCOPED_TRACE(testing::Message() << "base " << base << " count " << count);
  RowEvents valid;
  RowEvents all;
  for (uint32_t i = 0; i != count; ++i) {
    const auto idx = fmt.sel->get_index(base + i);
    if (fmt.validity.RowIsValid(idx)) {
      valid.push_back(int64_t{i} * kMaskRows + static_cast<int64_t>(idx));
      all.push_back(valid.back());
    } else {
      all.push_back(-1 - int64_t{i});
    }
  }
  const auto row = [](auto& on_event) {
    return [&](uint32_t i, uint32_t idx) {
      return on_event(int64_t{i} * kMaskRows + idx);
    };
  };
  const auto null = [](auto& on_event) {
    return [&](uint32_t i) { return on_event(-1 - int64_t{i}); };
  };
  CheckRowEvents(valid, [&](auto& on_event) {
    return analysis::ForEachValidRow(fmt, duckdb::idx_t{base}, count,
                                     row(on_event));
  });
  CheckRowEvents(all, [&](auto& on_event) {
    return analysis::ForEachValidRow(fmt, duckdb::idx_t{base}, count,
                                     row(on_event), null(on_event));
  });
  if (base != 0) {
    return;
  }
  CheckRowEvents(valid, [&](auto& on_event) {
    return analysis::ForEachValidRow(fmt, count, row(on_event));
  });
  CheckRowEvents(all, [&](auto& on_event) {
    return analysis::ForEachValidRow(fmt, count, row(on_event), null(on_event));
  });
  RowEvents invalid;
  absl::c_copy_if(all, std::back_inserter(invalid),
                  [](int64_t event) { return event < 0; });
  CheckRowEvents(invalid, [&](auto& on_event) {
    return analysis::ForEachInvalidRow(fmt, count, null(on_event));
  });
  ASSERT_EQ(!invalid.empty(), analysis::HasInvalidRows(fmt, count));
  RowEvents runs;
  for (uint32_t i = 0; i != count; ++i) {
    if (all[i] < 0) {
      continue;
    }
    if (i == 0 || all[i - 1] < 0) {
      runs.push_back(int64_t{i} * kMaskRows);
    }
    ++runs.back();
  }
  CheckRowEvents(runs, [&](auto& on_event) {
    return analysis::ForEachValidRun(
      fmt, count, [&](uint32_t first, uint32_t length) {
        return on_event(int64_t{first} * kMaskRows + length);
      });
  });
}

}  // namespace

TEST(validity_loop_tests, match_a_check_of_every_row) {
  std::mt19937 random{42};
  duckdb::SelectionVector reversed{kMaskRows};
  duckdb::SelectionVector repeated{kMaskRows};
  for (uint32_t i = 0; i != kMaskRows; ++i) {
    reversed.set_index(i, kMaskRows - 1 - i);
    repeated.set_index(i, i / 3);
  }
  const duckdb::SelectionVector* const selections[] = {
    duckdb::FlatVector::IncrementalSelectionVector(), &reversed, &repeated};
  const auto one_in = [&](uint32_t n) { return random() % n == 0; };
  const std::function<bool(uint32_t)> patterns[] = {
    [](uint32_t) { return true; },
    [](uint32_t) { return false; },
    [](uint32_t i) { return i % 2 == 0; },
    [](uint32_t i) { return i / 64 % 2 == 0; },
    [](uint32_t i) { return i == 63 || i == 64 || i == 128; },
    [](uint32_t i) { return i != 0 && i != 63 && i != 64 && i != 191; },
    [&](uint32_t) { return one_in(50); },
    [&](uint32_t) { return one_in(2); },
    [&](uint32_t) { return !one_in(50); },
  };
  for (const auto* sel : selections) {
    duckdb::UnifiedVectorFormat fmt;
    fmt.sel = sel;
    ASSERT_TRUE(fmt.validity.CannotHaveNull());
    for (const auto count : {0U, 1U, 64U, 200U}) {
      CheckRowLoops(fmt, 0, count);
    }
    for (const auto& pattern : patterns) {
      fmt.validity = duckdb::ValidityMask{kMaskRows};
      fmt.validity.Initialize(kMaskRows);
      for (uint32_t i = 0; i != kMaskRows; ++i) {
        if (!pattern(i)) {
          fmt.validity.SetInvalid(i);
        }
      }
      for (const auto base : {0U, 70U}) {
        for (const auto count : {0U, 1U, 2U, 57U, 63U, 64U, 65U, 128U, 190U}) {
          CheckRowLoops(fmt, base, count);
        }
      }
    }
  }
}

TEST(token_sink_tests, next_bulk_and_flag_preservation) {
  constexpr auto kCap = irs::TokenBatch::kCapacity;
  size_t flushes = 0;
  const auto on_flush = [&](irs::TokenBatch& batch,
                            std::span<const irs::DocRun>) {
    ++flushes;
    ASSERT_EQ(kCap, batch.count);
  };
  tests::FnTokenSink sink{irs::TokenLayout::TermsPosOffs, on_flush};
  auto& w = sink.writer;

  BulkMockTokenizer stream;
  const std::string bulk_value(kCap + 100, 'v');
  ASSERT_TRUE(stream.Fill(bulk_value, w, {sink.layout}));
  ASSERT_EQ(1, flushes);

  const std::string exact_refill(kCap - 100 + 1, 'v');
  ASSERT_TRUE(stream.Fill(exact_refill, w, {sink.layout}));
  ASSERT_EQ(2, flushes);
  w.Discard();
}

TEST(token_sink_tests, intern) {
  std::string small = "short";
  std::string exact(duckdb::string_t::INLINE_LENGTH, 'a');
  std::string big(duckdb::string_t::INLINE_LENGTH + 1, 'b');
  std::string huge(100, 'c');

  const auto view = [](const std::string& s) {
    return irs::bytes_view{reinterpret_cast<const irs::byte_type*>(s.data()),
                           s.size()};
  };
  std::vector<std::string> seen;
  size_t flushes = 0;
  const auto check = [&](irs::TokenBatch& batch, irs::DocRuns) {
    ++flushes;
    for (uint32_t i = 0; i < batch.count; ++i) {
      const auto& t = batch.terms[i];
      seen.emplace_back(t.GetData(), t.GetSize());
    }
  };
  tests::FnTokenSink fn{irs::TokenLayout::Terms, check};
  auto& sink = fn.writer;
  tests::EmitCopy<irs::TokenLayout::Terms>(sink, view(small));
  tests::EmitCopy<irs::TokenLayout::Terms>(sink, view(exact));
  tests::EmitCopy<irs::TokenLayout::Terms>(sink, view(big));
  tests::EmitCopy<irs::TokenLayout::Terms>(sink, view(huge));

  const std::string small_copy = small;
  const std::string exact_copy = exact;
  const std::string big_copy = big;
  const std::string huge_copy = huge;
  small.assign(small.size(), '!');
  exact.assign(exact.size(), '!');
  big.assign(big.size(), '!');
  huge.assign(huge.size(), '!');

  sink.Finish();
  ASSERT_EQ(1, flushes);
  ASSERT_EQ(4, seen.size());

  ASSERT_EQ(small_copy, seen[0]);
  ASSERT_EQ(exact_copy, seen[1]);
  ASSERT_EQ(big_copy, seen[2]);
  ASSERT_EQ(huge_copy, seen[3]);
}

TEST(token_sink_tests, value_run_sink) {
  constexpr auto kCap = irs::TokenBatch::kCapacity;
  std::vector<std::vector<irs::DocRun>> flushed_runs;
  std::vector<bool> flushed_open;
  const auto on_flush = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    flushed_runs.emplace_back(runs.begin(), runs.end());
    flushed_open.push_back(runs.tail_open);
  };
  tests::FnTokenSink root{irs::TokenLayout::Terms, on_flush};
  auto& w = root.writer;

  w.BeginValue(7, 0);
  for (int i = 0; i < 3; ++i) {
    w.Emit<irs::TokenLayout::Terms>(duckdb::string_t{"a", 1});
  }
  w.EndValue();
  ASSERT_TRUE(flushed_runs.empty());
  ASSERT_EQ(1, w.Runs().size());
  ASSERT_EQ(7, w.Runs()[0].doc);
  ASSERT_EQ(3, w.Runs()[0].ntokens);

  w.BeginValue(8, 0);
  for (size_t i = 0; i < kCap + 5; ++i) {
    w.Emit<irs::TokenLayout::Terms>(duckdb::string_t{"b", 1});
  }
  w.EndValue();
  ASSERT_EQ(1, flushed_runs.size());
  ASSERT_EQ(2, flushed_runs[0].size());
  ASSERT_EQ(7, flushed_runs[0][0].doc);
  ASSERT_EQ(8, flushed_runs[0][1].doc);
  ASSERT_EQ(kCap - 3, flushed_runs[0][1].ntokens);
  ASSERT_TRUE(flushed_open[0]);
  ASSERT_EQ(1, w.Runs().size());
  ASSERT_EQ(8, w.Runs()[0].doc);
  ASSERT_EQ(8, w.Runs()[0].ntokens);

  w.BeginValue(8, 0);
  for (size_t staged = 8; staged < kCap; ++staged) {
    w.Emit<irs::TokenLayout::Terms>(duckdb::string_t{"c", 1});
  }
  w.EndValue();
  w.BeginValue(9, 0);
  w.Emit<irs::TokenLayout::Terms>(duckdb::string_t{"d", 1});
  w.EndValue();
  ASSERT_EQ(2, flushed_runs.size());
  ASSERT_FALSE(flushed_open[1]);
  for (const auto& run : flushed_runs[1]) {
    ASSERT_NE(9, run.doc);
  }
  ASSERT_EQ(1, w.Runs().size());
  ASSERT_EQ(9, w.Runs()[0].doc);
  ASSERT_EQ(1, w.Runs()[0].ntokens);

  w.BeginValue(10, 0);
  w.EndValue();
  ASSERT_EQ(2, w.Runs().size());
  ASSERT_EQ(10, w.Runs()[1].doc);
  ASSERT_EQ(0, w.Runs()[1].ntokens);
  w.Discard();
}

namespace {

class SynthTermTokenizer final
  : public tests::MockTokenizer<SynthTermTokenizer> {
 public:
  static constexpr uint32_t kCount = 1500;

  static std::string Term(uint32_t i) {
    return "synthesized-long-term-" + std::to_string(i);
  }

  static constexpr std::string_view type_name() noexcept {
    return "synth_term_tokenizer";
  }

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t, irs::TokenSink& sink) {
    for (uint32_t i = 0; i < kCount; ++i) {
      const auto term = Term(i);
      sink.Emit<Layout>(term.size(), [&](irs::byte_type* mem) {
        std::memcpy(mem, term.data(), term.size());
        return static_cast<uint32_t>(term.size());
      });
    }
    return true;
  }
};

}  // namespace

TEST(token_sink_tests, value_tokens) {
  irs::analysis::DelimitedTokenizer stream{","};
  std::string csv;
  for (size_t i = 0; i < 1500; ++i) {
    csv += "t" + std::to_string(i) + ",";
  }
  csv.pop_back();

  irs::ValueAnalyzer analyzer;
  irs::ValueTokens tokens;
  ASSERT_TRUE(analyzer.Analyze(stream, csv, tokens));

  const auto terms = tokens.terms();
  ASSERT_EQ(1500, terms.size());
  ASSERT_EQ("t0"sv, std::string_view(terms[0].GetData(), terms[0].GetSize()));
  ASSERT_EQ("t1499"sv,
            std::string_view(terms[1499].GetData(), terms[1499].GetSize()));

  ASSERT_TRUE(analyzer.Analyze(stream, "a,b", tokens));
  ASSERT_EQ(2, tokens.terms().size());
  ASSERT_EQ("a"sv, std::string_view(tokens.terms()[0].GetData(),
                                    tokens.terms()[0].GetSize()));
}

TEST(token_sink_tests, value_tokens_keep_synthesized_terms) {
  SynthTermTokenizer stream;
  irs::ValueAnalyzer analyzer;
  irs::ValueTokens tokens;
  ASSERT_TRUE(analyzer.Analyze(stream, "input", tokens));

  const auto terms = tokens.terms();
  ASSERT_EQ(SynthTermTokenizer::kCount, terms.size());
  for (uint32_t i = 0; i < SynthTermTokenizer::kCount; ++i) {
    SCOPED_TRACE(testing::Message() << "term=" << i);
    ASSERT_EQ(SynthTermTokenizer::Term(i),
              std::string_view(terms[i].GetData(), terms[i].GetSize()));
  }
}

namespace {

class OneTokenMockTokenizer final
  : public tests::MockTokenizer<OneTokenMockTokenizer,
                                irs::TokenTraits{.unique = true}> {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "one_token_mock_tokenizer";
  }

  template<irs::TokenLayout Layout>
  bool DoFill(duckdb::string_t raw, irs::TokenSink& sink) {
    const std::string_view value{raw.GetData(), raw.GetSize()};
    if (value == "!") {
      return false;
    }
    const auto size = static_cast<uint32_t>(value.size());
    sink.Emit<Layout>(irs::MakeTermView(value), irs::Offs{0, size});
    return true;
  }
};

}  // namespace

TEST(token_sink_tests, unique_hint) {
  OneTokenMockTokenizer stream;
  ASSERT_TRUE(stream.Traits().unique);
  ASSERT_TRUE(irs::KeywordTokenizer{}.Traits().unique);
  ASSERT_FALSE(tests::EmptyTokenizer{}.Traits().unique);

  const std::string a{"aaa"};
  const std::string b{"bbb"};
  const std::string bad{"!"};

  {
    const duckdb::string_t vals[] = {{a.data(), 3}, {b.data(), 3}};
    size_t flushes = 0;
    const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
      ++flushes;
      ASSERT_EQ(batch.count, runs.size());
    };
    tests::FnTokenSink sink{irs::TokenLayout::Terms, check};
    tests::FillColumn(stream, vals, 1, sink.writer, sink.layout);
    sink.writer.Finish();
    ASSERT_EQ(1, flushes);
  }

  {
    const duckdb::string_t vals[] = {
      {a.data(), 3}, {bad.data(), 1}, {b.data(), 3}};
    size_t flushes = 0;
    const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
      ++flushes;
      ASSERT_EQ(3, runs.size());
      ASSERT_EQ(2, batch.count);
    };
    tests::FnTokenSink sink{irs::TokenLayout::Terms, check};
    tests::FillColumn(stream, vals, 1, sink.writer, sink.layout);
    sink.writer.Finish();
    ASSERT_EQ(1, flushes);
  }

  {
    tests::FnTokenSink sink{irs::TokenLayout::Terms,
                            [](irs::TokenBatch&, irs::DocRuns) {}};
    ASSERT_TRUE(stream.Fill(a, sink.writer, {sink.layout}));
    ASSERT_TRUE(sink.writer.Runs().empty());
  }

  {
    tests::EmptyTokenizer empty;
    const duckdb::string_t vals[] = {{a.data(), 3}};
    size_t flushes = 0;
    const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
      ++flushes;
      ASSERT_EQ(0, batch.count);
      ASSERT_EQ(1, runs.size());
    };
    tests::FnTokenSink sink{irs::TokenLayout::Terms, check};
    tests::FillColumn(empty, vals, 1, sink.writer, sink.layout);
    sink.writer.Finish();
    ASSERT_EQ(1, flushes);
  }
}

TEST(token_sink_tests, rejected_value_records_empty_run) {
  tests::EmptyTokenizer empty;
  const std::string a{"abc"};
  size_t flushes = 0;
  const auto check = [&](irs::TokenBatch& batch, irs::DocRuns runs) {
    ++flushes;
    ASSERT_EQ(0, batch.count);
    ASSERT_EQ(1, runs.size());
    ASSERT_EQ(42, runs[0].doc);
    ASSERT_EQ(0, runs[0].ntokens);
  };
  tests::FnTokenSink sink{irs::TokenLayout::Terms, check};
  ASSERT_FALSE(
    empty.Fill(duckdb::string_t{a.data(), 3}, 42, sink.writer, {sink.layout}));
  ASSERT_EQ(1, sink.writer.Runs().size());
  ASSERT_EQ(0, sink.writer.Runs()[0].ntokens);
  sink.writer.Finish();
  ASSERT_EQ(1, flushes);
}

TEST(token_sink_tests, interned_spike_survives_arena_reclaim) {
  std::vector<std::string> seen;
  const auto on_flush = [&](irs::TokenBatch& batch,
                            std::span<const irs::DocRun>) {
    for (uint32_t i = 0; i < batch.count; ++i) {
      const auto& t = batch.terms[i];
      seen.emplace_back(t.GetData(), t.GetSize());
    }
  };
  tests::FnTokenSink sink{irs::TokenLayout::Terms, on_flush};
  auto& w = sink.writer;

  const std::string big(100 * 1024, 'x');
  const std::string small(64, 's');
  const std::string_view values[] = {big, small, big};
  irs::doc_id_t doc = 1;
  for (const auto v : values) {
    w.BeginValue(doc++, 0);
    tests::EmitCopy<irs::TokenLayout::Terms>(w,
                                             irs::ViewCast<irs::byte_type>(v));
    w.EndValue();
    w.Finish();
  }

  ASSERT_EQ(3, seen.size());
  ASSERT_EQ(big, seen[0]);
  ASSERT_EQ(small, seen[1]);
  ASSERT_EQ(big, seen[2]);
}

TEST(token_sink_tests, run_capacity_forced_cycle) {
  constexpr auto kCap = irs::TokenBatch::kCapacity;
  std::vector<std::vector<irs::DocRun>> flushed;
  std::vector<uint32_t> flushed_counts;
  const auto on_flush = [&](irs::TokenBatch& batch,
                            std::span<const irs::DocRun> runs) {
    flushed.emplace_back(runs.begin(), runs.end());
    flushed_counts.push_back(batch.count);
  };
  tests::FnTokenSink root{irs::TokenLayout::Terms, on_flush};
  auto& w = root.writer;

  for (uint32_t d = 1; d <= kCap; ++d) {
    w.BeginValue(d, 0);
    if ((d % 2) == 0) {
      w.Emit<irs::TokenLayout::Terms>(duckdb::string_t{"x", 1});
    }
    w.EndValue();
  }
  ASSERT_EQ(1, flushed.size());
  ASSERT_EQ(kCap, flushed[0].size());
  ASSERT_EQ(kCap / 2, flushed_counts[0]);
  for (uint32_t d = 1; d <= kCap; ++d) {
    ASSERT_EQ(d, flushed[0][d - 1].doc);
    ASSERT_EQ((d % 2) == 0 ? 1 : 0, flushed[0][d - 1].ntokens);
  }
  ASSERT_EQ(0, w.Runs().size());

  w.BeginValue(kCap + 1, 0);
  w.Emit<irs::TokenLayout::Terms>(duckdb::string_t{"y", 1});
  w.EndValue();
  w.Finish();
  ASSERT_EQ(2, flushed.size());
  ASSERT_EQ(1, flushed[1].size());
  ASSERT_EQ(kCap + 1, flushed[1][0].doc);
  ASSERT_EQ(1, flushed[1][0].ntokens);
}
