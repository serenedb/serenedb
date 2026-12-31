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
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/error/sql_exception.hpp"
#include "server/remote/files/s3/store.hpp"
#include "server/session/connection.hpp"
#include "server/session/file_opener.hpp"

namespace irs::httpfs::s3::tests {
namespace {

struct Operation {
  Op op;
  http::Method method;
};

constexpr Operation kOperations[] = {
  {Op::Head, http::Method::Head},     {Op::Get, http::Method::Get},
  {Op::Put, http::Method::Put},       {Op::Delete, http::Method::Delete},
  {Op::List, http::Method::Get},      {Op::DeleteMany, http::Method::Post},
  {Op::Begin, http::Method::Post},    {Op::Part, http::Method::Put},
  {Op::Complete, http::Method::Post}, {Op::Abort, http::Method::Delete},
  {Op::Copy, http::Method::Put},
};

constexpr auto kCustomerKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
constexpr auto kCustomerDigest = "hRasmdxgYDKV3nvbahU1MA==";

Config SignedConfig(Kind kind = Kind::S3) {
  return {
    .route = {.kind = kind, .prefix = kind == Kind::Gcs ? "gs://" : "s3://"},
    .profile = kind,
    .automatic = false,
    .endpoint =
      Endpoint::Parse("https://STORE.example:443/a%20b/proxy/", false),
    .region = kind == Kind::Gcs ? "auto" : "us-east-1",
    .credentials = {"key", "secret", "token"}};
}

struct Prepared {
  std::string url;
  http::HeaderMap headers;
};

Prepared Prepare(S3Store& store, const Call& call, Attempts& attempts) {
  Prepared result;
  store.Prepare(call, result.url, result.headers, attempts);
  return result;
}

Prepared Prepare(S3Store& store, const Call& call) {
  Attempts attempts{http::Options{}};
  return Prepare(store, call, attempts);
}

TEST(S3RequestTest, encode_path_and_sorted_query_once) {
  S3Store store{SignedConfig(), "bucket", {}, nullptr, "s3://bucket/"};
  Call call{.key = "dir/a b%2F+c",
            .query = {{"z", "a/b"}, {"x", "z"}, {"a+b", ""}, {"x", "a"}}};
  const auto request = Prepare(store, call);
  EXPECT_EQ(request.url,
            "https://bucket.store.example/a%20b/proxy/dir/"
            "a%20b%252F%2Bc?a%2Bb=&x=a&x=z&z=a%2Fb");
  EXPECT_EQ(request.headers.Find("Host"), "bucket.store.example");
  EXPECT_EQ(request.headers.Find("x-amz-security-token"), "token");
  EXPECT_EQ(request.headers.Find("x-amz-content-sha256"),
            aws::kEmptyPayloadHash);
  std::reverse(call.query.begin(), call.query.end());
  EXPECT_EQ(Prepare(store, call).url, request.url);
  S3Store dotted{
    SignedConfig(), "bucket.with.dot", {}, nullptr, "s3://bucket.with.dot/"};
  EXPECT_EQ(Prepare(dotted, {.key = "key"}).url,
            "https://store.example/a%20b/proxy/bucket.with.dot/key");
  EXPECT_EQ(Prepare(dotted, {.op = Op::List, .key = "ignored"}).url,
            "https://store.example/a%20b/proxy/bucket.with.dot/");
}

TEST(S3RequestTest, only_a_bucket_that_is_a_host_name_goes_into_the_host) {
  const auto url = [](std::string_view endpoint, std::string_view bucket) {
    auto config = SignedConfig();
    config.endpoint = Endpoint::Parse(endpoint, true);
    S3Store store{std::move(config),
                  std::string{bucket},
                  {},
                  nullptr,
                  absl::StrCat("s3://", bucket, "/")};
    return Prepare(store, {.key = "key"}).url;
  };
  EXPECT_EQ(url("http://store.example", "under_score.dot"),
            "http://under_score.dot.store.example/key");
  EXPECT_EQ(url("https://store.example", "elsewhere#"),
            "https://store.example/elsewhere%23/key");
  EXPECT_EQ(url("https://127.0.0.1", "bucket"), "https://127.0.0.1/bucket/key");
}

TEST(S3RequestTest, owns_transport_and_authentication_headers) {
  for (auto header :
       {"Host", "AUTHORIZATION", "content-length", "Content-Type",
        "Content-Md5", "RANGE", "If-Match", "if-none-match", "X-AMZ-Date",
        "x-amz-content-sha256", "X-Amz-Security-Token", "x-amz-request-payer",
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-aws-kms-key-id",
        "x-amz-server-side-encryption-customer-key",
        "x-amz-server-side-encryption-customer-key-md5",
        "x-amz-server-side-encryption-customer-algorithm",
        "X-Amz-Copy-Source"}) {
    http::Options options{.extra_headers = {{header, "override"}}};
    EXPECT_THROW(
      S3Store(SignedConfig(), "bucket", options, nullptr, "s3://bucket/"),
      irs::InvalidParameterValue)
      << header;
  }
  http::Options duplicate{
    .extra_headers = {{"x-amz-meta-key", "one"}, {"X-Amz-Meta-Key", "two"}}};
  EXPECT_THROW(
    S3Store(SignedConfig(), "bucket", duplicate, nullptr, "s3://bucket/"),
    irs::InvalidParameterValue);
  for (auto header : {"X-Goog-User-Project", "x-goog-if-generation-match",
                      "x-goog-copy-source"}) {
    http::Options options{.extra_headers = {{header, "override"}}};
    EXPECT_THROW(S3Store(SignedConfig(Kind::Gcs), "bucket", options, nullptr,
                         "gs://bucket/"),
                 irs::InvalidParameterValue);
    S3Store store{SignedConfig(), "bucket", options, nullptr, "s3://bucket/"};
    EXPECT_EQ(Prepare(store, {}).headers.Find(header), "override");
  }
}

TEST(S3RequestTest, region_correction_preserves_request_and_retry_budget) {
  http::Options options{.retries = 1,
                        .retry_wait = std::chrono::milliseconds{0},
                        .extra_headers = {{"x-amz-meta-empty", ""},
                                          {"X-Amz-Meta-Value", "one  two"}}};
  for (bool automatic : {true, false}) {
    auto config = SignedConfig();
    config.automatic = automatic;
    if (automatic) {
      config.endpoint = Endpoint::Parse("s3.us-east-1.amazonaws.com", true);
    }
    S3Store store{std::move(config), "bucket", options, nullptr,
                  "s3://bucket/key"};
    const Version version{VersionKind::S3VersionId, "version/one"};
    Call call{.key = "key"};
    store.Select(call, {.version = &version});
    Attempts attempts{options};
    const auto before = Prepare(store, call, attempts);
    const auto original = store.Settings();
    const Failure timeout{.status = 400,
                          .body = "<Error><Code>RequestTimeout</Code></Error>"};
    EXPECT_EQ(store.Recover(call, timeout, attempts), Recovery::Retry);
    Failure redirect{.status = 301};
    redirect.headers.Set("x-amz-bucket-region", "us-west-2");
    EXPECT_EQ(store.Recover(call, redirect, attempts), Recovery::Retry);
    EXPECT_TRUE(store.Redirected());
    const auto after = Prepare(store, call, attempts);
    EXPECT_EQ(original->region, "us-east-1");
    EXPECT_EQ(store.Settings()->region, "us-west-2");
    EXPECT_EQ(
      after.headers.Find("Host"),
      automatic ? "bucket.s3.us-west-2.amazonaws.com" : "bucket.store.example");
    for (const auto* request : {&before, &after}) {
      EXPECT_TRUE(request->url.ends_with("/key?versionId=version%2Fone"));
      EXPECT_EQ(request->headers.Find("X-Amz-Meta-Empty"), "");
      EXPECT_EQ(request->headers.Find("x-amz-meta-value"), "one  two");
      const auto auth = request->headers.Find("Authorization");
      ASSERT_TRUE(auth);
      EXPECT_TRUE(auth->contains("x-amz-meta-empty;x-amz-meta-value"));
    }
    EXPECT_NE(before.headers.Find("Authorization"),
              after.headers.Find("Authorization"));
    EXPECT_EQ(store.Recover(call, timeout, attempts), Recovery::Fail);
    Attempts next{options};
    Prepare(store, call, next);
    EXPECT_EQ(store.Recover(call, timeout, next), Recovery::Retry);
  }
}

TEST(S3RequestTest, provider_headers_and_authentication) {
  for (int mode : {0, 1, 2}) {
    auto config = SignedConfig(Kind::Gcs);
    config.user_project = "project";
    config.requester_pays = true;
    if (mode == 0) {
      config.credentials = {};
    } else if (mode == 1) {
      config.bearer = "access-token";
    }
    S3Store store{std::move(config), "bucket", {}, nullptr, "gs://bucket/"};
    for (auto op : {Op::Head, Op::Get, Op::List, Op::Delete, Op::DeleteMany,
                    Op::Put, Op::Begin, Op::Part, Op::Complete, Op::Abort}) {
      const auto request = Prepare(store, {.op = op, .key = "key"});
      EXPECT_EQ(request.headers.Find("x-goog-user-project"), "project");
      EXPECT_FALSE(request.headers.Contains("x-amz-request-payer"));
      const auto auth = request.headers.Find("Authorization");
      if (mode == 0) {
        EXPECT_FALSE(auth);
      } else if (mode == 1) {
        EXPECT_EQ(auth, "Bearer access-token");
      } else {
        ASSERT_TRUE(auth);
        EXPECT_TRUE(auth->contains("/auto/s3/aws4_request"));
        EXPECT_TRUE(auth->contains("x-goog-user-project"));
      }
    }
    const auto previous_host = store.Settings()->endpoint.host;
    store.SetRegion("us-central1");
    EXPECT_EQ(store.Settings()->endpoint.host, previous_host);
  }
}

TEST(S3RequestTest, generation_conditions_are_signed_and_provider_specific) {
  const Version generation{VersionKind::GcsGeneration, "115"};
  S3Store gcs{SignedConfig(Kind::Gcs), "bucket", {}, nullptr, "gs://bucket/"};
  S3Store s3{SignedConfig(), "bucket", {}, nullptr, "s3://bucket/"};
  Call check{.key = "key"};
  gcs.Select(check,
             {.condition = Condition::Generation, .condition_value = "115"});
  auto request = Prepare(gcs, check);
  EXPECT_EQ(request.headers.Find("x-goog-if-generation-match"), "115");
  EXPECT_FALSE(request.headers.Contains("If-Match"));
  EXPECT_TRUE(request.headers.Find("Authorization")
                ->contains("x-goog-if-generation-match"));
  Call explicit_version{.key = "key"};
  gcs.Select(explicit_version, {.version = &generation});
  request = Prepare(gcs, explicit_version);
  EXPECT_TRUE(request.url.ends_with("/key?generation=115"));
  EXPECT_FALSE(request.headers.Contains("x-goog-if-generation-match"));
  EXPECT_THROW(s3.Select(explicit_version, {.version = &generation}),
               irs::FeatureNotSupported);
  EXPECT_THROW(s3.Select(check, {.condition = Condition::Generation,
                                 .condition_value = "115"}),
               irs::FeatureNotSupported);
}

TEST(S3RequestTest, encryption_headers_depend_on_operation) {
  for (bool customer_key : {true, false}) {
    auto config = SignedConfig();
    config.requester_pays = true;
    if (customer_key) {
      config.sse = SseKey::Create(kCustomerKey);
    } else {
      config.kms_key_id = "kms-key";
    }
    S3Store store{std::move(config), "bucket", {}, nullptr, "s3://bucket/"};
    for (const auto& [op, method] : kOperations) {
      const auto request =
        Prepare(store, {.method = method, .op = op, .key = "key"});
      const auto& headers = request.headers;
      const auto auth = headers.Find("Authorization");
      ASSERT_TRUE(auth);
      EXPECT_EQ(headers.Find("x-amz-request-payer"), "requester");
      EXPECT_TRUE(auth->contains("x-amz-request-payer"));
      const bool kms =
        !customer_key && (op == Op::Put || op == Op::Begin || op == Op::Copy);
      const bool sse = customer_key && op != Op::List && op != Op::Delete &&
                       op != Op::DeleteMany && op != Op::Abort;
      EXPECT_EQ(headers.Contains("x-amz-server-side-encryption"), kms);
      EXPECT_EQ(headers.Contains("x-amz-server-side-encryption-aws-kms-key-id"),
                kms);
      for (auto name : {"x-amz-server-side-encryption-customer-algorithm",
                        "x-amz-server-side-encryption-customer-key",
                        "x-amz-server-side-encryption-customer-key-md5"}) {
        EXPECT_EQ(headers.Contains(name), sse);
        EXPECT_EQ(auth->contains(name), sse);
      }
      if (sse) {
        EXPECT_EQ(
          headers.Find("x-amz-server-side-encryption-customer-algorithm"),
          "AES256");
        EXPECT_EQ(headers.Find("x-amz-server-side-encryption-customer-key"),
                  kCustomerKey);
        EXPECT_EQ(headers.Find("x-amz-server-side-encryption-customer-key-md5"),
                  kCustomerDigest);
      }
    }
  }
}

TEST(S3RequestTest, provider_error_context_and_malformed_xml) {
  for (auto kind : {Kind::S3, Kind::Gcs, Kind::R2}) {
    S3Store store{SignedConfig(kind), "bucket", {}, nullptr, "s3://bucket/"};
    const auto auth = store.Explain({}, {.status = 403});
    EXPECT_EQ(auth.contains("GCS authentication"), kind == Kind::Gcs);
    EXPECT_EQ(auth.contains("R2 authentication"), kind == Kind::R2);
    EXPECT_EQ(auth.contains("TYPE S3"), kind == Kind::S3);
    Failure region{
      .status = 400,
      .body =
        "<Error><Code>InvalidAccessKeyId</Code><Message>A&amp;B</Message>"
        "<AWSAccessKeyId>wrong</AWSAccessKeyId></Error>"};
    region.headers.Set("x-amz-bucket-region", "us-west-2");
    const auto detail = store.Explain({}, region);
    EXPECT_TRUE(detail.contains("InvalidAccessKeyId: A&B"));
    EXPECT_TRUE(detail.contains("wrong"));
    EXPECT_EQ(detail.contains("us-west-2"), kind == Kind::S3);
    region.body = "<Error><Code>InvalidAccessKeyId</Code>";
    EXPECT_FALSE(store.Explain({}, region).contains("InvalidAccessKeyId"));
  }
}

TEST(S3RequestTest, retryable_operations_share_a_budget_across_failures) {
  S3Store store{SignedConfig(), "bucket", {}, nullptr, "s3://bucket/"};
  const http::Options options{.retries = 1,
                              .retry_wait = std::chrono::milliseconds{0}};
  for (const auto& [op, method] : kOperations) {
    const Failure timeout{
      .status = 400,
      .body =
        op == Op::Head ? "" : "<Error><Code>RequestTimeout</Code></Error>"};
    Call call{.method = method, .op = op, .key = "key"};
    Attempts attempts{options};
    Prepare(store, call, attempts);
    const auto expected =
      op == Op::Head || op == Op::Begin || op == Op::DeleteMany
        ? Recovery::Fail
        : Recovery::Retry;
    EXPECT_EQ(store.Recover(call, timeout, attempts), expected);
    EXPECT_EQ(store.Recover(call, timeout, attempts), Recovery::Fail);
  }
}

TEST(S3RequestTest, only_completion_retries_transient_post_failures) {
  S3Store store{SignedConfig(), "bucket", {}, nullptr, "s3://bucket/"};
  for (auto op : {Op::Begin, Op::Complete, Op::DeleteMany}) {
    Call call{.method = http::Method::Post, .op = op, .key = "key"};
    const auto recover = [&](const Failure& failure, uint32_t retries = 1) {
      Attempts attempts{http::Options{
        .retries = retries, .retry_wait = std::chrono::milliseconds{0}}};
      Prepare(store, call, attempts);
      return store.Recover(call, failure, attempts);
    };
    const auto expected = op == Op::Complete ? Recovery::Retry : Recovery::Fail;
    for (auto code :
         {"InternalError", "OperationAborted", "SlowDown", "ServiceUnavailable",
          "TooManyRequests", "RequestTimeout"}) {
      const Failure failure{
        .status = 400,
        .body = std::string{"<Error><Code>"} + code + "</Code></Error>"};
      EXPECT_EQ(recover(failure), expected) << code;
      EXPECT_EQ(recover(failure, 0), Recovery::Fail) << code;
    }
    for (uint16_t status : {429, 500, 502, 503, 504}) {
      EXPECT_EQ(recover({.status = status}), expected) << status;
    }
    EXPECT_EQ(recover({.status = 400,
                       .body = "<Error><Code>AccessDenied</Code></Error>"}),
              Recovery::Fail);
    EXPECT_EQ(recover({.status = 0}), Recovery::Fail);
  }
}

TEST(S3RequestTest, credential_refresh_preserves_redirect_and_pinned_version) {
  duckdb::Connection connection;
  const auto execute = [&](std::string_view sql) {
    auto result = connection.Query(sql);
    result->Complete();
    result->ThrowIfError();
  };
  execute("BEGIN");
  execute(
    "CREATE SECRET refresh_request_test (TYPE s3, KEY_ID 'new-key', SECRET "
    "'new-secret', "
    "SSE_C_KEY 'ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA=', "
    "REGION 'unused', ENDPOINT 'other.example', SCOPE 's3://bucket/')");
  sdb::ConnectionFileOpener opener{*connection.context};
  connection.context->RunFunctionInTransaction([&] {
    for (const auto status : {400, 401, 403}) {
      for (bool refresh : {false, true}) {
        auto config = SignedConfig();
        config.refresh = refresh;
        config.sse = SseKey::Create(kCustomerKey);
        S3Store store{
          std::move(config), "bucket", {}, &opener, "s3://bucket/key"};
        const Version version{VersionKind::S3VersionId, "version"};
        Call call{.key = "key"};
        store.Select(call, {.version = &version});
        Attempts attempts{http::Options{
          .retries = 1, .retry_wait = std::chrono::milliseconds{0}}};
        Attempts concurrent{http::Options{}};
        Prepare(store, call, attempts);
        Prepare(store, call, concurrent);
        const Failure timeout{
          .status = 400, .body = "<Error><Code>RequestTimeout</Code></Error>"};
        EXPECT_EQ(store.Recover(call, timeout, attempts), Recovery::Retry);
        Failure redirect{.status = 301};
        redirect.headers.Set("x-amz-bucket-region", "us-west-2");
        EXPECT_EQ(store.Recover(call, redirect, attempts), Recovery::Retry);
        Prepare(store, call, attempts);
        Failure auth{.status = static_cast<uint16_t>(status),
                     .body = "<Error><Code>ExpiredToken</Code></Error>"};
        const auto expected = refresh ? Recovery::Retry : Recovery::Fail;
        EXPECT_EQ(store.Recover(call, auth, attempts), expected);
        EXPECT_EQ(store.Recover(call, auth, concurrent), expected);
        EXPECT_EQ(store.Settings()->region, "us-west-2");
        EXPECT_EQ(store.Settings()->endpoint.host, "store.example");
        const auto request = Prepare(store, call, attempts);
        EXPECT_TRUE(request.url.ends_with("/key?versionId=version"));
        const auto signed_by = request.headers.Find("Authorization");
        ASSERT_TRUE(signed_by);
        EXPECT_TRUE(signed_by->contains(refresh ? "Credential=new-key/"
                                                : "Credential=key/"));
        EXPECT_EQ(
          request.headers.Find("x-amz-server-side-encryption-customer-key-md5"),
          refresh ? "dT1y7SEiqn6YCJ3QeqwoIw==" : kCustomerDigest);
        EXPECT_EQ(store.Recover(call, auth, attempts), Recovery::Fail);
        EXPECT_EQ(store.Recover(call, timeout, attempts), Recovery::Fail);
      }
    }
  });
  execute("ROLLBACK");
}

}  // namespace
}  // namespace irs::httpfs::s3::tests
