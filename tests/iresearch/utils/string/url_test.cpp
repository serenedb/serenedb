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

#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/string/url.hpp"

namespace {

namespace url = irs::url;

TEST(url_test, encodes_what_is_not_plain) {
  std::string out = "q=";
  url::AppendEncoded(out, "a b/\xC3\xA9~");
  EXPECT_EQ(out, "q=a%20b%2F%C3%A9~");
  out.clear();
  url::AppendEncoded(out, "a b/c", url::kPathBytes);
  EXPECT_EQ(out, "a%20b/c");
  EXPECT_EQ(url::EncodedSize("a b", url::kUnreserved), 5);
}

TEST(url_test, joins_parameters) {
  std::string out;
  url::AppendParameter(out, "a", "1&2");
  url::AppendParameter(out, "b", "");
  EXPECT_EQ(out, "a=1%262&b=");
}

TEST(url_test, decodes) {
  EXPECT_EQ(url::Decoded("a%20b%2f"), "a b/");
  EXPECT_EQ(url::Decoded("a+b"), "a+b");
  EXPECT_EQ(url::Decoded("100%"), "100%");
  EXPECT_EQ(url::Decoded("%4"), "%4");
  EXPECT_EQ(url::Decoded("%zz%41"), "%zzA");
  std::string out = "x";
  EXPECT_EQ(url::AppendDecoded(out, "a+b%2B", true), "a b+");
  EXPECT_EQ(out, "xa b+");
}

TEST(url_test, every_byte_survives) {
  std::string bytes;
  for (int c = 0; c != 256; ++c) {
    bytes += static_cast<char>(c);
  }
  std::string encoded;
  url::AppendEncoded(encoded, bytes);
  EXPECT_EQ(url::Decoded(encoded), bytes);
}

TEST(url_test, trailing_slashes) {
  EXPECT_EQ(url::WithoutSlashes("s3://b/k//"), "s3://b/k");
  EXPECT_EQ(url::WithoutSlashes("k"), "k");
  EXPECT_EQ(url::WithoutSlashes("//"), "");
}

TEST(url_test, parameters_of_a_query) {
  std::vector<std::pair<std::string, std::string>> seen;
  url::ForEachParameter(
    "a=1&&b&c=&d=2=3",
    [&](std::string_view name, std::optional<std::string_view> value) {
      seen.emplace_back(name, value.value_or("none"));
    });
  const std::vector<std::pair<std::string, std::string>> expected{
    {"a", "1"}, {"b", "none"}, {"c", ""}, {"d", "2=3"}};
  EXPECT_EQ(seen, expected);
}

}  // namespace
