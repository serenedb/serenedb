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

#include "iresearch/utils/icu/segment/sentences.hpp"
#include <iterator>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests/iresearch/utils/icu/break_test_utils.hpp"
#include "gtest/gtest.h"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using Span = std::pair<size_t, size_t>;

std::vector<Span> Sentences(std::string_view text) {
  std::vector<Span> out;
  irs::analysis::segment::ForEachSentence(
    text.data(), text.size(),
    [&](size_t begin, size_t end) { out.emplace_back(begin, end); });
  return out;
}

std::vector<Span> Newlines(std::string_view text) {
  std::vector<Span> out;
  irs::analysis::segment::ForEachNewline(
    text.data(), text.size(),
    [&](size_t begin, size_t end) { out.emplace_back(begin, end); });
  return out;
}

const auto& Cases() {
  static const auto cases = tests::LoadBreakTestCases(
    TestEnv::resource("unicode/SentenceBreakTest.txt").c_str());
  return cases;
}

}  // namespace

TEST(sentence_engine_test, sentence_break_test_conformance) {
  ASSERT_GT(Cases().size(), 400u);
  size_t failures = 0;
  for (const auto& c : Cases()) {
    std::vector<Span> expected;
    for (size_t k = 0; k + 1 < c.boundaries.size(); ++k) {
      expected.emplace_back(c.boundaries[k], c.boundaries[k + 1]);
    }
    const auto actual = Sentences(c.bytes);
    if (actual != expected) {
      ++failures;
      EXPECT_EQ(expected, actual) << "line: " << c.line;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(sentence_engine_test, block_seams) {
  size_t failures = 0;
  for (const auto& c : Cases()) {
    for (const size_t pad : {1, 30, 31, 32, 33, 63, 64, 95}) {
      const std::string prefix = std::string(pad - 1, 'a') + "\n";
      const auto text = prefix + c.bytes;
      std::vector<Span> expected{{0, pad}};
      for (size_t k = 0; k + 1 < c.boundaries.size(); ++k) {
        expected.emplace_back(pad + c.boundaries[k], pad + c.boundaries[k + 1]);
      }
      if (Sentences(text) != expected) {
        ++failures;
        ADD_FAILURE() << "pad: " << pad << " line: " << c.line;
      }
    }
    if (failures > 20) {
      break;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(sentence_engine_test, newlines) {
  const std::string text =
    "mixed\r\nnel\xC2\x85ls\xE2\x80\xA8ps\xE2\x80\xA9tail\v\f\n\r\r\n"
    "\xC2\xA0\xE2\x80\xA7\xE2\x80";
  EXPECT_EQ((std::vector<Span>{{5, 7},
                               {10, 12},
                               {14, 17},
                               {19, 22},
                               {26, 27},
                               {27, 28},
                               {28, 29},
                               {29, 30},
                               {30, 32}}),
            Newlines(text));
  EXPECT_EQ((std::vector<Span>{{0, 1}}), Newlines("\r"));
  EXPECT_TRUE(Newlines("").empty());
  std::string long_text(100, 'x');
  long_text[31] = '\n';
  long_text[32] = '\r';
  long_text[33] = '\n';
  long_text[64] = '\xC2';
  long_text[65] = '\x85';
  EXPECT_EQ((std::vector<Span>{{31, 32}, {32, 34}, {64, 66}}),
            Newlines(long_text));
}

TEST(sentence_engine_test, terminators_among_letters_of_their_lead) {
  const std::string_view sentences[] = {
    "\xED\x95\x9C\xEA\xB5\xAD\xEC\x96\xB4\xE3\x80\x82",
    "\xE0\xA4\xB9\xE0\xA4\xBF\xE0\xA4\x82\xE0\xA4\xA6\xE0\xA5\x80\xE0\xA5\xA4 ",
    "\xEA\xB0\x80\xEA\xB0\x80\xEA\xB0\x80\xEF\xBC\x8E",
    "\xE3\x81\x82\xE3\x81\x84\xEF\xBC\x81",
    "\xEA\xB0\x80\xE2\x80\x94\xEA\xB0\x80\xE2\x80\xBD"};
  std::mt19937 rng{11};
  size_t failures = 0;
  for (size_t pad = 1; pad <= 70; ++pad) {
    std::string text = std::string(pad - 1, 'a') + "\n";
    std::vector<Span> expected{{0, pad}};
    for (size_t i = 0; i < 30; ++i) {
      const auto sentence = sentences[rng() % std::size(sentences)];
      expected.emplace_back(text.size(), text.size() + sentence.size());
      text += sentence;
    }
    if (Sentences(text) != expected) {
      ++failures;
      ADD_FAILURE() << "pad: " << pad;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(sentence_engine_test, newlines_match_reference) {
  const auto reference = [](std::string_view text) {
    std::vector<Span> out;
    const auto byte = [&](size_t i) {
      return i < text.size() ? static_cast<uint8_t>(text[i]) : uint8_t{0};
    };
    for (size_t i = 0; i < text.size();) {
      size_t length = 0;
      if (byte(i) == '\r') {
        length = byte(i + 1) == '\n' ? 2 : 1;
      } else if (byte(i) >= '\n' && byte(i) <= '\f') {
        length = 1;
      } else if (byte(i) == 0xC2 && byte(i + 1) == 0x85) {
        length = 2;
      } else if (byte(i) == 0xE2 && byte(i + 1) == 0x80 &&
                 (byte(i + 2) == 0xA8 || byte(i + 2) == 0xA9)) {
        length = 3;
      }
      if (length == 0) {
        ++i;
        continue;
      }
      out.emplace_back(i, i + length);
      i += length;
    }
    return out;
  };
  const std::string_view pieces[] = {
    "\n",           "\r",           "\r\n", "\v",       "\f",   "\xC2\x85",
    "\xE2\x80\xA8", "\xE2\x80\xA9", "\xC2", "\xE2\x80", "\xE2", "\xC2\xA0",
    "\xE2\x80\xA7", "\xE2\x80\xAA", "\x85", "\xD0\x96"};
  std::mt19937 rng{7};
  size_t failures = 0;
  for (size_t iteration = 0; iteration < 20000 && failures < 10; ++iteration) {
    std::string text;
    const size_t count = rng() % 40;
    for (size_t i = 0; i < count; ++i) {
      if (rng() % 2 == 0) {
        text.append(rng() % 70, 'x');
      } else {
        text.append(pieces[rng() % std::size(pieces)]);
      }
    }
    if (Newlines(text) != reference(text)) {
      ++failures;
      ADD_FAILURE() << "iteration: " << iteration;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(sentence_engine_test, prose) {
  const std::string_view text =
    "Mr. Smith arrived at 3.30 p.m. and left. Did the U.S. agree?! "
    "\"Yes.\" (It did.) etc. 5 apples.\nNext";
  std::vector<std::string_view> sentences;
  for (const auto [begin, end] : Sentences(text)) {
    sentences.push_back(text.substr(begin, end - begin));
  }
  EXPECT_EQ(
    (std::vector<std::string_view>{
      "Mr. ", "Smith arrived at 3.30 p.m. and left. ", "Did the U.S. agree?! ",
      "\"Yes.\" ", "(It did.) etc. 5 apples.\n", "Next"}),
    sentences);
}
