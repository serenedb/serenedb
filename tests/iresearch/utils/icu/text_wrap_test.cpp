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

#include <gtest/gtest.h>

#include "iresearch/utils/icu/text_wrap.hpp"

namespace {

using namespace irs::utf8_utils;

using Lines = std::vector<std::string>;

TEST(text_wrap_test, width_ignores_colors) {
  EXPECT_EQ(VisibleWidth("abc"), 3);
  EXPECT_EQ(VisibleWidth("\033[1;31mabc\033[0m"), 3);
  EXPECT_EQ(VisibleWidth("\033[31"), 0);
  EXPECT_EQ(VisibleWidth("\xE4\xB8\xAD"), 2);
}

TEST(text_wrap_test, cuts_between_characters) {
  EXPECT_EQ(CutToWidth("abc", 3), "abc");
  EXPECT_EQ(CutToWidth("abc", 2), "ab");
  EXPECT_EQ(CutToWidth("a\xE4\xB8\xAD", 2), "a");
  EXPECT_EQ(TruncateToWidth("abcd", 4), "abcd");
  EXPECT_EQ(TruncateToWidth("abcd", 3), "ab\u2026");
  EXPECT_EQ(TruncateToWidth("abcd", 1), "\u2026");
}

TEST(text_wrap_test, wraps_at_spaces) {
  EXPECT_EQ(WordWrap("", 10), Lines{""});
  EXPECT_EQ(WordWrap("one two three", 7), (Lines{"one two", "three"}));
  EXPECT_EQ(WordWrap("one  two", 80), Lines{"one two"});
  EXPECT_EQ(WordWrap("\033[1mone\033[0m two", 7),
            Lines{"\033[1mone\033[0m two"});
}

}  // namespace
