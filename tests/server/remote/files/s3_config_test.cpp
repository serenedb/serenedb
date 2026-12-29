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

#include <array>
#include <cstdint>
#include <limits>
#include <string>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/remote/files/s3/config.hpp"
#include "server/remote/files/upload.hpp"

namespace irs::httpfs::s3::tests {
namespace {

constexpr uint64_t kMiB = 1ULL << 20;
constexpr uint64_t kGiB = 1ULL << 30;
constexpr uint64_t kDefaultLimit = 80000000000;

TEST(S3ConfigTest, builtin_routes_and_aliases) {
  const std::array aliases{std::string{"oss://"}};
  for (const auto url : {"s3://a/b", "S3A://a/b", "s3n://a/b"}) {
    const auto route = Match(url, aliases);
    ASSERT_TRUE(route);
    EXPECT_EQ(route->kind, Kind::S3);
    EXPECT_FALSE(route->alias);
    const auto config = Resolve(nullptr, url);
    EXPECT_EQ(config.endpoint.host, "s3.amazonaws.com");
    EXPECT_TRUE(config.automatic);
  }
  for (const auto url : {"gs://a/b", "gcs://a/b", "gcss://a/b"}) {
    const auto config = Resolve(nullptr, url);
    EXPECT_EQ(config.profile, Kind::Gcs);
    EXPECT_EQ(config.endpoint.host, "storage.googleapis.com");
    EXPECT_EQ(config.style, Style::Path);
    EXPECT_TRUE(config.region.empty());
  }
  EXPECT_THROW(Resolve(nullptr, "r2://a/b"), duckdb::IOException);
  const auto route = Match("OSS://a/b", aliases);
  ASSERT_TRUE(route);
  EXPECT_EQ(route->kind, Kind::S3);
  EXPECT_TRUE(route->alias);
  EXPECT_FALSE(Match("oss://a/b", {}));
  EXPECT_FALSE(Match("http://a/b", aliases));
  EXPECT_FALSE(Match("osss://a/b", aliases));
}

TEST(S3ConfigTest, endpoint_normalization) {
  EXPECT_TRUE(Endpoint::Parse("  ", true).Empty());
  EXPECT_EQ(Endpoint::Parse(" HTTP://Example.Com:80/a/b/// ", true).Canonical(),
            "http://example.com/a/b");
  EXPECT_EQ(Endpoint::Parse("HTTPS://ExAmple.com:443", false).Canonical(),
            "https://example.com");
  EXPECT_EQ(Endpoint::Parse("HOST:1/proxy/http://elsewhere", true).Canonical(),
            "https://host:1/proxy/http://elsewhere");
  const auto address = Endpoint::Parse("127.0.0.1:65535/base", false);
  EXPECT_TRUE(address.Address());
  EXPECT_EQ(address.Canonical(), "http://127.0.0.1:65535/base");
  const auto v6 = Endpoint::Parse("https://[2001:DB8::1]:444/a%2Fb", false);
  EXPECT_TRUE(v6.Address());
  EXPECT_EQ(v6.host, "2001:db8::1");
  EXPECT_EQ(v6.Authority(), "[2001:db8::1]:444");
  EXPECT_EQ(v6.base_path, "/a%2Fb");
  for (const auto text :
       {"s3://host",     "http://",        "https:///path", "host?x=1",
        "host#fragment", "user:pass@host", "host name",     "bad:port",
        "host:0",        "host:65536",     "host:",         ":90",
        "::1",           "[::1",           "[:::]",         "[::1]extra",
        "[::1]:-1",      "host/a/../b",    "host/./b",      "host/path%0x",
        "host/a\\b"}) {
    EXPECT_THROW(Endpoint::Parse(text, true), duckdb::InvalidInputException)
      << text;
  }
  EXPECT_EQ(ParseStyle(""), Style::Virtual);
  EXPECT_EQ(ParseStyle("virtual"), Style::Virtual);
  EXPECT_EQ(ParseStyle("vhost"), Style::Virtual);
  EXPECT_EQ(ParseStyle("path"), Style::Path);
  EXPECT_THROW(ParseStyle("Path"), duckdb::InvalidInputException);
}

TEST(S3ConfigTest, version_parameters_are_opt_in) {
  Config config;
  constexpr auto kUrl = "s3://bucket/a+b?s3_version_id=one%2Ftwo%2Bthree";
  auto object = ParseObject(kUrl, config);
  EXPECT_EQ(object.key, "a+b?s3_version_id=one%2Ftwo%2Bthree");
  EXPECT_FALSE(object.version.IsSet());
  EXPECT_EQ(Display(kUrl, config), kUrl);
  config.url_parameters = true;
  object = ParseObject(kUrl, config);
  EXPECT_EQ(object.key, "a+b");
  EXPECT_EQ(object.bucket, "bucket");
  EXPECT_EQ(object.version.kind, VersionKind::S3VersionId);
  EXPECT_EQ(object.version.value, "one/two+three");
  EXPECT_EQ(Display(kUrl, config), "s3://bucket/a+b");
  EXPECT_THROW(ParseObject("s3://a/b?s3_version_id=v&s3_version_id=w", config),
               duckdb::IOException);
  for (auto url : {"s3://a/b?s3_version_id=", "s3://a/b?gcs_generation=123"}) {
    EXPECT_THROW(ParseObject(url, config), duckdb::InvalidInputException)
      << url;
  }
  config.route.kind = Kind::Gcs;
  EXPECT_THROW(
    ParseObject("gs://a/b?gcs_generation=123&s3_version_id=v", config),
    duckdb::InvalidInputException);
  EXPECT_EQ(ParseObject("gs://a/b?gcs_generation=0007", config).version.value,
            "7");
  EXPECT_EQ(
    ParseVersion(VersionKind::GcsGeneration, "18446744073709551615").value,
    "18446744073709551615");
  for (auto value : {"", "0", "00", "-1", "+1", " 12", "2.0", "12a",
                     "18446744073709551616"}) {
    EXPECT_THROW(ParseVersion(VersionKind::GcsGeneration, value),
                 duckdb::InvalidInputException)
      << value;
  }
}

TEST(S3ConfigTest, customer_key_requires_canonical_base64_and_256_bits) {
  constexpr auto kKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
  const auto sse = SseKey::Create(kKey);
  EXPECT_EQ(sse.key, kKey);
  EXPECT_EQ(sse.md5, "hRasmdxgYDKV3nvbahU1MA==");
  for (const auto invalid :
       {"", "bad!", "YQ==", "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY",
        "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWZ=",
        "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWYx"}) {
    EXPECT_THROW(SseKey::Create(invalid), duckdb::InvalidInputException)
      << invalid;
  }
}

TEST(S3ConfigTest, adaptive_part_sizes) {
  for (const auto provider : {Kind::S3, Kind::Gcs}) {
    const Config config{.profile = provider};
    EXPECT_EQ(config.DeleteBatch(), 1000);
    const auto policy = config.Policy();
    EXPECT_EQ(policy.checksum, provider == Kind::S3);
    EXPECT_TRUE(policy.adaptive);
    const auto defaults = UploadConfig::Create(policy, kDefaultLimit, 10000);
    EXPECT_EQ(defaults.max_file_size, kDefaultLimit);
    EXPECT_EQ(defaults.max_parts, 10000);
    EXPECT_EQ(defaults.growth_interval, 910);
    EXPECT_EQ(defaults.TargetPartSize(0), 5 * kMiB);
    EXPECT_EQ(defaults.TargetPartSize(909), 5 * kMiB);
    EXPECT_EQ(defaults.TargetPartSize(910), 10 * kMiB);
    EXPECT_EQ(defaults.TargetPartSize(1819), 10 * kMiB);
    EXPECT_EQ(defaults.TargetPartSize(1820), 20 * kMiB);
    EXPECT_EQ(defaults.TargetPartSize(9100), 5 * kGiB);
    EXPECT_EQ(defaults.TargetPartSize(9999), 5 * kGiB);
    const auto small = UploadConfig::Create(policy, 16 * kMiB, 11);
    EXPECT_EQ(small.growth_interval, 1);
    EXPECT_EQ(small.TargetPartSize(0), 5 * kMiB);
    EXPECT_EQ(small.TargetPartSize(1), 10 * kMiB);
    EXPECT_EQ(small.TargetPartSize(10), 5 * kGiB);
    EXPECT_EQ(small.DirectPartSize(0, 7 * kMiB), 7 * kMiB);
    EXPECT_EQ(small.DirectPartSize(0, 5 * kGiB + kMiB), 5 * kGiB);
    uint64_t capacity = 0;
    for (uint32_t i = 0; i < small.max_parts; ++i) {
      capacity += small.TargetPartSize(i);
    }
    const auto next = UploadConfig::Create(policy, capacity + 1, 11);
    EXPECT_EQ(next.initial_part_size,
              policy.min_part + duckdb::Storage::DEFAULT_BLOCK_SIZE +
                duckdb::Storage::DEFAULT_BLOCK_HEADER_SIZE);
    EXPECT_EQ(UploadConfig::Create(policy, 5 * kGiB, 1).initial_part_size,
              5 * kGiB);
    EXPECT_EQ(
      UploadConfig::Create(policy, 50000 * kGiB, 10000).initial_part_size,
      5 * kGiB);
  }
}

TEST(S3ConfigTest, invalid_upload_limits) {
  auto policy = Config{}.Policy();
  EXPECT_THROW(UploadConfig::Create(policy, 0, 1),
               duckdb::InvalidInputException);
  EXPECT_THROW(UploadConfig::Create(policy, 1, 0),
               duckdb::InvalidInputException);
  EXPECT_THROW(UploadConfig::Create(policy, 1, 10001),
               duckdb::InvalidInputException);
  EXPECT_THROW(UploadConfig::Create(policy, 50000 * kGiB + 1, 10000),
               duckdb::InvalidInputException);
  EXPECT_THROW(
    UploadConfig::Create(policy, std::numeric_limits<uint64_t>::max(), 10000),
    duckdb::InvalidInputException);
  policy.max_parts = std::numeric_limits<uint32_t>::max();
  const auto maximum = UploadConfig::Create(policy, 1, policy.max_parts);
  EXPECT_EQ(maximum.growth_interval, policy.max_parts / 11 + 1);
  EXPECT_EQ(maximum.TargetPartSize(0), policy.min_part);
  policy.min_part++;
  EXPECT_THROW(UploadConfig::Create(policy, 1, 1),
               duckdb::InvalidConfigurationException);
  policy.min_part = 0;
  EXPECT_THROW(UploadConfig::Create(policy, 1, 1),
               duckdb::InvalidConfigurationException);
  policy.min_part = policy.max_part + 1;
  EXPECT_THROW(UploadConfig::Create(policy, 1, 1),
               duckdb::InvalidConfigurationException);
  policy.min_part = policy.max_part;
  policy.max_parts = 0;
  EXPECT_THROW(UploadConfig::Create(policy, 1, 1),
               duckdb::InvalidConfigurationException);
}

TEST(S3ConfigTest, fixed_part_size_uses_provider_limits_without_overflow) {
  UploadPolicy policy{.adaptive = false,
                      .max_parts = 10,
                      .min_part = 3 * kMiB,
                      .max_part = 25 * kMiB};
  const auto upload = UploadConfig::Create(policy, 12 * kMiB, 1);
  EXPECT_EQ(upload.TargetPartSize(0), 12 * kMiB);
  EXPECT_EQ(upload.TargetPartSize(9), 12 * kMiB);
  EXPECT_EQ(upload.DirectPartSize(0, 20 * kMiB), 12 * kMiB);
  EXPECT_EQ(UploadConfig::Create(policy, 25 * kMiB, 1).initial_part_size,
            25 * kMiB);
  policy.max_part = std::numeric_limits<uint64_t>::max();
  policy.min_part = policy.max_part / 2 + 1;
  EXPECT_EQ(UploadConfig::Create(policy, policy.max_part, 1).initial_part_size,
            policy.max_part);
}

TEST(S3ConfigTest, r2_uses_fixed_part_sizes) {
  const Config config{.profile = Kind::R2};
  EXPECT_EQ(config.DeleteBatch(), 700);
  const auto policy = config.Policy();
  EXPECT_FALSE(policy.adaptive);
  EXPECT_EQ(policy.max_part, 5115 * kMiB);
  EXPECT_EQ(policy.max_object, 5115 * kGiB);
  const auto upload = UploadConfig::Create(policy, kDefaultLimit, 10000);
  EXPECT_EQ(upload.TargetPartSize(0), 8 * kMiB);
  EXPECT_EQ(upload.TargetPartSize(9999), 8 * kMiB);
  EXPECT_EQ(upload.DirectPartSize(0, 16 * kMiB), 8 * kMiB);
  uint64_t lower = 1;
  for (const auto tier :
       {8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 5115}) {
    const auto upper = tier * kMiB;
    const auto smallest = UploadConfig::Create(policy, lower, 1);
    EXPECT_EQ(smallest.TargetPartSize(0), upper);
    EXPECT_EQ(smallest.TargetPartSize(1), upper);
    EXPECT_EQ(UploadConfig::Create(policy, upper, 1).initial_part_size, upper);
    lower = upper + 1;
  }
  EXPECT_EQ(
    UploadConfig::Create(policy, policy.max_object, 1024).initial_part_size,
    policy.max_part);
  EXPECT_THROW(UploadConfig::Create(policy, policy.max_object + 1, 10000),
               duckdb::InvalidInputException);
  EXPECT_THROW(UploadConfig::Create(policy, policy.max_object, 1023),
               duckdb::InvalidInputException);
}

}  // namespace
}  // namespace irs::httpfs::s3::tests
