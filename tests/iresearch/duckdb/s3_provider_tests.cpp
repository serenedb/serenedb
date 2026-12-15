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

#include <iresearch/common/open_file_info.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/httpfs/http/http_object_version.hpp>
#include <iresearch/httpfs/s3/s3_endpoint.hpp>
#include <iresearch/httpfs/s3/s3_provider.hpp>
#include <string>
#include <string_view>

#include "tests_shared.hpp"

namespace {

constexpr std::string_view kEtag = "\"9e107d9d372bb6826bd81d3542a419d6\"";

duckdb::S3Provider Provider(duckdb::S3ProviderType type, std::string prefix) {
  return duckdb::S3Provider::Resolve(
    {type, std::move(prefix)},
    duckdb::NormalizedS3Endpoint::Parse("storage.googleapis.com", true));
}

duckdb::HTTPObjectVersion Reopened(const duckdb::S3Provider& provider,
                                   const std::string& version_tag) {
  duckdb::ExtendedOpenFileInfo info;
  info.options.emplace("etag", duckdb::Value(version_tag));
  return provider.ReadObjectVersion(info);
}

TEST(s3_provider_test, gcs_version_tag_reopens_its_generation) {
  const auto gcs = Provider(duckdb::S3ProviderType::GCS, "gs://");
  const auto tag = gcs.GetVersionTag(
    {duckdb::HTTPObjectVersionType::GCS_GENERATION, "1765756800000001"},
    std::string{kEtag});
  const auto version = Reopened(gcs, tag);
  ASSERT_EQ(duckdb::HTTPObjectVersionType::GCS_GENERATION, version.GetType());
  EXPECT_EQ("1765756800000001", version.GetValue());
  EXPECT_EQ(tag, gcs.GetVersionTag(version, std::string{kEtag}));
}

TEST(s3_provider_test, explicit_generation_wins_over_version_tag) {
  const auto gcs = Provider(duckdb::S3ProviderType::GCS, "gs://");
  duckdb::ExtendedOpenFileInfo info;
  info.options.emplace("gcs_generation", duckdb::Value("7"));
  info.options.emplace("etag",
                       duckdb::Value(gcs.GetVersionTag(
                         {duckdb::HTTPObjectVersionType::GCS_GENERATION, "9"},
                         std::string{kEtag})));
  const auto version = gcs.ReadObjectVersion(info);
  ASSERT_EQ(duckdb::HTTPObjectVersionType::GCS_GENERATION, version.GetType());
  EXPECT_EQ("7", version.GetValue());
}

TEST(s3_provider_test, gcs_open_without_metadata_selects_no_version) {
  const auto gcs = Provider(duckdb::S3ProviderType::GCS, "gs://");
  EXPECT_FALSE(gcs.ReadObjectVersion(duckdb::ExtendedOpenFileInfo{}).IsSet());
}

TEST(s3_provider_test, etag_version_tag_selects_no_version) {
  const auto gcs = Provider(duckdb::S3ProviderType::GCS, "gs://");
  EXPECT_FALSE(
    Reopened(gcs, gcs.GetVersionTag({}, std::string{kEtag})).IsSet());
  const auto s3 = Provider(duckdb::S3ProviderType::S3, "s3://");
  EXPECT_FALSE(Reopened(s3, s3.GetVersionTag({}, std::string{kEtag})).IsSet());
}

}  // namespace
