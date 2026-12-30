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

#pragma once

#include <absl/strings/str_cat.h>

#include <chrono>
#include <memory>
#include <string_view>
#include <utility>

#include "server/remote/files/s3/store.hpp"
#include "tests/server/network/http/test_server.hpp"

namespace irs::httpfs::tests {

inline http::test::Reply Respond(std::string_view status, std::string_view body,
                                 std::string_view headers = {}) {
  return {absl::StrCat("HTTP/1.1 ", status, "\r\nContent-Length: ", body.size(),
                       "\r\n", headers, "\r\n", body)};
}

inline std::shared_ptr<s3::S3Store> LocalStore(const http::test::Server& server,
                                               uint32_t retries = 0,
                                               s3::Kind kind = s3::Kind::S3) {
  s3::Config config{
    .route = {.kind = kind,
              .prefix = kind == s3::Kind::Gcs ? "gs://" : "s3://"},
    .profile = kind,
    .automatic = false,
    .style = s3::Style::Path,
    .endpoint = s3::Endpoint::Parse(server.Url("/base/"), false)};
  http::Options options{.retries = retries,
                        .retry_wait = std::chrono::milliseconds{0}};
  return std::make_shared<s3::S3Store>(
    std::move(config), "bucket", std::move(options), nullptr, "s3://bucket/");
}

}  // namespace irs::httpfs::tests
