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

#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "tests/iresearch/utils/icu/break_test_utils.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::utf8_utils::CountGraphemes;
using irs::utf8_utils::ForEachGrapheme;

std::vector<uint32_t> Boundaries(std::string_view text) {
  std::vector<uint32_t> out{0};
  ForEachGrapheme(text.data(), text.size(), [&](size_t begin, size_t end) {
    EXPECT_EQ(out.back(), begin);
    out.push_back(static_cast<uint32_t>(end));
  });
  return out;
}

std::vector<uint32_t> SteppedBoundaries(std::string_view text) {
  std::vector<uint32_t> out{0};
  for (size_t pos = 0; pos < text.size();) {
    pos = irs::utf8_utils::NextGraphemeBoundary(text.data(), text.size(), pos);
    out.push_back(static_cast<uint32_t>(pos));
  }
  return out;
}

std::string Cp(uint32_t cp) {
  char buf[irs::utf8_utils::kMaxCharSize];
  return {buf, irs::utf8_utils::FromChar32(cp, buf)};
}

const auto& Cases() {
  static const auto cases = tests::LoadBreakTestCases(
    TestEnv::resource("unicode/GraphemeBreakTest.txt").c_str());
  return cases;
}

TEST(utf8_grapheme_test, grapheme_break_test_conformance) {
  ASSERT_GT(Cases().size(), 700u);
  size_t failures = 0;
  for (const auto& c : Cases()) {
    std::vector<uint32_t> expected = c.boundaries;
    if (c.bytes.empty()) {
      expected = {0};
    }
    if (Boundaries(c.bytes) != expected ||
        SteppedBoundaries(c.bytes) != expected ||
        CountGraphemes(c.bytes.data(), c.bytes.size()) != expected.size() - 1) {
      ++failures;
      ADD_FAILURE() << "line: " << c.line;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(utf8_grapheme_test, block_seams) {
  size_t failures = 0;
  for (const auto& c : Cases()) {
    for (const size_t pad : {1, 29, 30, 31, 32, 33, 62, 63, 64, 95}) {
      const std::string prefix = std::string(pad - 1, 'a') + "\n";
      const auto text = prefix + c.bytes + "\x01" + std::string(40, 'b');
      std::vector<uint32_t> expected;
      for (uint32_t i = 0; i <= pad; ++i) {
        expected.push_back(i);
      }
      for (size_t k = 1; k < c.boundaries.size(); ++k) {
        expected.push_back(static_cast<uint32_t>(pad + c.boundaries[k]));
      }
      for (uint32_t i = 1; i <= 41; ++i) {
        expected.push_back(static_cast<uint32_t>(pad + c.bytes.size() + i));
      }
      if (Boundaries(text) != expected ||
          CountGraphemes(text.data(), text.size()) != expected.size() - 1) {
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

TEST(utf8_grapheme_test, fast_path_matches_stepping) {
  std::vector<std::string> pool = {"a", "Z", " ", "\r", "\n", "\r\n", "\t"};
  for (const uint32_t cp :
       {0xA9u,    0xADu,    0xE9u,    0x301u,   0x308u,   0x3B1u,   0x416u,
        0x483u,   0x5D0u,   0x600u,   0x6DDu,   0x903u,   0x915u,   0x93Fu,
        0x94Du,   0x924u,   0xE33u,   0x1100u,  0x1161u,  0x11A8u,  0xAC00u,
        0xAC01u,  0x200Cu,  0x200Du,  0x2014u,  0x231Au,  0x3042u,  0x4E00u,
        0xFE0Fu,  0xFF21u,  0x1F1E6u, 0x1F1E7u, 0x1F3FBu, 0x1F468u, 0x1F469u,
        0xE0061u, 0x10FFFFu}) {
    pool.push_back(Cp(cp));
  }
  for (const std::string_view invalid :
       {"\xFF", "\x80", "\xC3", "\xE2\x82", "\xF0\x9F\x91", "\xC0\x80",
        "\xED\xA0\x80", "\xF4\x90\x80\x80"}) {
    pool.emplace_back(invalid);
  }
  std::mt19937_64 rng{11};
  size_t failures = 0;
  for (size_t round = 0; round < 50000 && failures <= 20; ++round) {
    std::string text;
    const size_t pieces = rng() % 100;
    for (size_t k = 0; k < pieces; ++k) {
      text += pool[rng() % pool.size()];
    }
    const auto expected = SteppedBoundaries(text);
    if (Boundaries(text) != expected ||
        CountGraphemes(text.data(), text.size()) != expected.size() - 1) {
      ++failures;
      ADD_FAILURE() << "round " << round;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(utf8_grapheme_test, dense_runs_match_stepping) {
  std::vector<std::string> dense;
  for (const uint32_t cp :
       {0x915u, 0x924u, 0x93Cu, 0x93Fu, 0x941u, 0x94Du, 0xAC00u, 0x1161u,
        0x11A8u, 0x1F468u, 0x200Du, 0x1F3FBu, 0x1F1E6u, 0x301u}) {
    dense.push_back(Cp(cp));
  }
  const std::vector<std::string> simple = {"a", " ", "\n", Cp(0x416)};
  std::mt19937_64 rng{7};
  size_t failures = 0;
  for (size_t round = 0; round < 20000 && failures <= 20; ++round) {
    std::string text;
    const size_t pieces = rng() % 400;
    for (size_t k = 0; k < pieces; ++k) {
      if (rng() % 8 != 0) {
        text += dense[rng() % dense.size()];
        continue;
      }
      for (size_t run = 1 + rng() % 4; run != 0; --run) {
        text += simple[rng() % simple.size()];
      }
    }
    const auto expected = SteppedBoundaries(text);
    if (Boundaries(text) != expected ||
        CountGraphemes(text.data(), text.size()) != expected.size() - 1) {
      ++failures;
      ADD_FAILURE() << "round " << round;
    }
  }
  EXPECT_EQ(0u, failures);
}

TEST(utf8_grapheme_test, early_stop_in_dense_run) {
  std::string text;
  for (size_t k = 0; k < 60; ++k) {
    text += Cp(0x915) + Cp(0x93F) + Cp(0x924) + Cp(0x94D) + Cp(0x915) + " ";
  }
  const auto boundaries = Boundaries(text);
  for (size_t stop = 1; stop < boundaries.size(); ++stop) {
    std::vector<uint32_t> seen;
    ForEachGrapheme(text.data(), text.size(), [&](size_t begin, size_t) {
      seen.push_back(static_cast<uint32_t>(begin));
      return seen.size() < stop;
    });
    ASSERT_EQ(
      std::vector<uint32_t>(boundaries.begin(), boundaries.begin() + stop),
      seen)
      << stop;
  }
}

TEST(utf8_grapheme_test, previous_boundary) {
  const std::string text =
    "a" + Cp(0x1F468) + Cp(0x200D) + Cp(0x1F469) + "e" + Cp(0x301) + "\r\nz";
  const auto boundaries = Boundaries(text);
  for (size_t k = 1; k < boundaries.size(); ++k) {
    for (size_t pos = boundaries[k - 1] + 1; pos <= boundaries[k]; ++pos) {
      EXPECT_EQ(boundaries[k - 1], irs::utf8_utils::PrevGraphemeBoundary(
                                     text.data(), text.size(), pos));
    }
  }
  EXPECT_EQ(0u,
            irs::utf8_utils::PrevGraphemeBoundary(text.data(), text.size(), 0));
  EXPECT_EQ(4u, irs::utf8_utils::PrevGraphemeBoundary("ab\xFF"
                                                      "cd",
                                                      5, 5));
}

TEST(utf8_grapheme_test, render_width) {
  using irs::utf8_utils::RenderWidth;
  EXPECT_EQ(0u, RenderWidth(""));
  EXPECT_EQ(5u, RenderWidth("hello"));
  EXPECT_EQ(4u, RenderWidth("ab\tcd\n"));
  EXPECT_EQ(4u, RenderWidth(Cp(0x4E2D) + Cp(0x6587)));
  EXPECT_EQ(1u, RenderWidth("e" + Cp(0x301)));
  EXPECT_EQ(2u, RenderWidth(Cp(0x1F468) + Cp(0x200D) + Cp(0x1F469)));
  EXPECT_EQ(2u, RenderWidth(Cp(0xFF21)));
  EXPECT_EQ(1u, RenderWidth(Cp(0xAD)));
  EXPECT_EQ(2u, RenderWidth("a\xFF"));
  EXPECT_EQ(0u, irs::utf8_utils::CharWidth(0x200B));
  EXPECT_EQ(0u, irs::utf8_utils::CharWidth(0x300));
  EXPECT_EQ(1u, irs::utf8_utils::CharWidth(0x1160));
  EXPECT_EQ(2u, irs::utf8_utils::CharWidth(0x1F600));
  EXPECT_EQ(2u, irs::utf8_utils::CharWidth(0x3000));
  EXPECT_EQ(1u, irs::utf8_utils::CharWidth(0x7FFFD));
  EXPECT_EQ(1u, irs::utf8_utils::CharWidth(irs::utf8_utils::kInvalidChar32));
  const std::string text = "x" + Cp(0x4E2D) + Cp(0x301);
  EXPECT_EQ(1u, irs::utf8_utils::CharRenderWidth(text.data(), text.size(), 0));
  EXPECT_EQ(2u, irs::utf8_utils::CharRenderWidth(text.data(), text.size(), 1));
  EXPECT_EQ(0u, irs::utf8_utils::CharRenderWidth(text.data(), text.size(), 4));
}

TEST(utf8_grapheme_test, early_stop) {
  const std::string text = "abc" + Cp(0x1F1E6) + Cp(0x1F1E7) + "def";
  std::vector<size_t> seen;
  ForEachGrapheme(text.data(), text.size(), [&](size_t begin, size_t) {
    seen.push_back(begin);
    return seen.size() < 4;
  });
  EXPECT_EQ((std::vector<size_t>{0, 1, 2, 3}), seen);
}

}  // namespace
