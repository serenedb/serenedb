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

#include <absl/strings/str_cat.h>
#include <absl/time/civil_time.h>
#include <gtest/gtest.h>

#include <string>

#include "iresearch/utils/string/url.hpp"
#include "server/remote/cloud/aws/sigv4.hpp"

namespace irs::aws {
namespace {

const Credentials kCredentials{
  .access_key_id = "AKIAIOSFODNN7EXAMPLE",
  .secret_access_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
};

absl::Time May24() {
  return absl::FromCivil(absl::CivilSecond{2013, 5, 24, 0, 0, 0},
                         absl::UTCTimeZone());
}

std::string Expected(std::string_view headers, std::string_view signature) {
  return absl::StrCat(
    "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/"
    "aws4_request, SignedHeaders=",
    headers, ", Signature=", signature);
}

TEST(SigV4Test, SignsGetObjectWithRange) {
  const http::Header headers[] = {{"Range", "bytes=0-9"}};
  SigningKeys keys;
  for (auto* cache : {static_cast<SigningKeys*>(nullptr), &keys, &keys}) {
    const auto signature = Sign(kCredentials,
                                {.method = "GET",
                                 .host = "examplebucket.s3.amazonaws.com",
                                 .path = "/test.txt",
                                 .headers = headers,
                                 .region = "us-east-1",
                                 .service = "s3"},
                                May24(), cache);
    EXPECT_EQ(signature.Datetime(), "20130524T000000Z");
    EXPECT_EQ(signature.authorization,
              Expected("host;range;x-amz-content-sha256;x-amz-date",
                       "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039"
                       "c6036bdb41"));
  }
}

TEST(SigV4Test, SignsPutObjectWithPayload) {
  const std::string payload = "Welcome to Amazon S3.";
  const std::span<const char> pieces[] = {{payload.data(), 8},
                                          {payload.data() + 8, 13}};
  const auto digest = PayloadHash(pieces);
  const std::string_view hash{digest};
  EXPECT_EQ(hash,
            "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
  const http::Header headers[] = {{"x-amz-storage-class", "REDUCED_REDUNDANCY"},
                                  {"Date", "Fri, 24 May 2013 00:00:00 GMT"}};
  std::string path = "/";
  url::AppendEncoded(path, "test$file.text", url::kPathBytes);
  EXPECT_EQ(path, "/test%24file.text");
  const auto signature = Sign(kCredentials,
                              {.method = "PUT",
                               .host = "examplebucket.s3.amazonaws.com",
                               .path = path,
                               .headers = headers,
                               .payload_hash = hash,
                               .region = "us-east-1",
                               .service = "s3"},
                              May24(), nullptr);
  EXPECT_EQ(
    signature.authorization,
    Expected(
      "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class",
      "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"));
}

TEST(SigV4Test, SignsQueries) {
  const auto lifecycle = Sign(kCredentials,
                              {.method = "GET",
                               .host = "examplebucket.s3.amazonaws.com",
                               .path = "/",
                               .query = "lifecycle=",
                               .region = "us-east-1",
                               .service = "s3"},
                              May24(), nullptr);
  EXPECT_EQ(
    lifecycle.authorization,
    Expected(
      "host;x-amz-content-sha256;x-amz-date",
      "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"));
  const auto list = Sign(kCredentials,
                         {.method = "GET",
                          .host = "examplebucket.s3.amazonaws.com",
                          .path = "/",
                          .query = "max-keys=2&prefix=J",
                          .region = "us-east-1",
                          .service = "s3"},
                         May24(), nullptr);
  EXPECT_EQ(
    list.authorization,
    Expected(
      "host;x-amz-content-sha256;x-amz-date",
      "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"));
}

TEST(SigV4Test, SignsTheSessionTokenAndRederivesKeysPerScope) {
  auto credentials = kCredentials;
  credentials.session_token = "token";
  SigningKeys keys;
  const auto first = Sign(credentials,
                          {.method = "GET",
                           .host = "h",
                           .path = "/",
                           .region = "us-east-1",
                           .service = "s3"},
                          May24(), &keys);
  EXPECT_NE(first.authorization.find(
              "SignedHeaders=host;x-amz-content-sha256;x-amz-date;"
              "x-amz-security-token,"),
            std::string::npos);
  const auto other_region = Sign(credentials,
                                 {.method = "GET",
                                  .host = "h",
                                  .path = "/",
                                  .region = "eu-west-1",
                                  .service = "s3"},
                                 May24(), &keys);
  const auto uncached = Sign(credentials,
                             {.method = "GET",
                              .host = "h",
                              .path = "/",
                              .region = "eu-west-1",
                              .service = "s3"},
                             May24(), nullptr);
  EXPECT_EQ(other_region.authorization, uncached.authorization);
  EXPECT_NE(first.authorization, other_region.authorization);
}

}  // namespace
}  // namespace irs::aws
