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

TEST(url_test, splits) {
  const auto whole = url::Split("https://me:p@w@[::1]:8080/a/b?x=1&y=http://z");
  EXPECT_EQ(whole.scheme, "https");
  EXPECT_EQ(whole.user_info, "me:p@w");
  EXPECT_EQ(whole.authority, "[::1]:8080");
  EXPECT_EQ(whole.target, "/a/b?x=1&y=http://z");
  EXPECT_EQ(whole.Path(), "/a/b");
  EXPECT_EQ(whole.Query(), "x=1&y=http://z");

  const auto bare = url::Split("host:90?next=s3://b/@c");
  EXPECT_EQ(bare.scheme, "");
  EXPECT_EQ(bare.user_info, std::nullopt);
  EXPECT_EQ(bare.authority, "host:90");
  EXPECT_EQ(bare.Path(), "");
  EXPECT_EQ(bare.Query(), "next=s3://b/@c");

  const auto empty = url::Split("http://@/");
  EXPECT_EQ(empty.scheme, "http");
  EXPECT_EQ(empty.user_info, "");
  EXPECT_EQ(empty.authority, "");
  EXPECT_EQ(empty.Path(), "/");
  EXPECT_EQ(empty.Query(), "");

  for (const std::string_view text : {"", "a", "://a", "/a://b", "a:/b"}) {
    EXPECT_EQ(url::Split(text).scheme, "") << text;
  }
}

TEST(url_test, splits_hosts) {
  const auto expect = [](std::string_view authority, std::string_view name,
                         std::optional<std::string_view> port, bool bracketed,
                         bool bare_ipv6) {
    const auto host = url::SplitHost(authority);
    ASSERT_TRUE(host) << authority;
    EXPECT_EQ(host->name, name) << authority;
    EXPECT_EQ(host->port, port) << authority;
    EXPECT_EQ(host->bracketed, bracketed) << authority;
    EXPECT_EQ(host->IsBareIpv6(), bare_ipv6) << authority;
  };
  expect("host", "host", std::nullopt, false, false);
  expect("host:", "host", "", false, false);
  expect("host:90", "host", "90", false, false);
  expect(":90", "", "90", false, false);
  expect("[::1]", "::1", std::nullopt, true, false);
  expect("[::1]:90", "::1", "90", true, false);
  expect("fe80::1", "fe80:", "1", false, true);
  EXPECT_FALSE(url::SplitHost("[::1"));
  EXPECT_FALSE(url::SplitHost("[::1]90"));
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
