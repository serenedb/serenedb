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

#include <atomic>
#include <memory>
#include <string>
#include <string_view>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/remote/files/http_exception.hpp"
#include "server/remote/files/s3/file_system.hpp"
#include "server/session/connection.hpp"
#include "server/session/file_opener.hpp"
#include "tests/server/remote/files/remote_file_test_helpers.hpp"

namespace irs::httpfs::tests {
namespace {

using http::test::Reply;
using http::test::Server;

struct ObjectVersionTest : testing::Test {
  void Execute(std::string_view sql) {
    auto result = connection.Query(sql);
    result->Complete();
    result->ThrowIfError();
  }

  void Bind(const Server& server) {
    Execute("SET s3_enable_deprecated_url_parameters = true");
    Execute("BEGIN");
    for (auto type : {"gcs", "s3"}) {
      Execute(absl::StrCat(
        "CREATE SECRET version_test_", type, " (TYPE ", type,
        ", KEY_ID 'key', SECRET 'secret', URL_STYLE 'path', ENDPOINT '",
        server.Url(""), "')"));
    }
  }

  void TearDown() final {
    Execute("ROLLBACK");
    Execute("RESET s3_enable_deprecated_url_parameters");
    Execute("RESET force_download");
    Execute("RESET unsafe_disable_etag_checks");
  }

  auto Open(const std::string& path) {
    return fs.OpenFile(path,
                       duckdb::FileFlags::FILE_FLAGS_READ |
                         duckdb::FileFlags::FILE_FLAGS_DIRECT_IO,
                       &opener);
  }

  duckdb::Connection connection;
  sdb::ConnectionFileOpener opener{*connection.context};
  s3::S3FileSystem fs{
    duckdb::BufferManager::GetBufferManager(*connection.context)};
};

TEST_F(ObjectVersionTest, generation_replacement_is_detected_before_reading) {
  std::atomic<int> gets = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: "
        "\"same\"\r\nx-goog-generation: 10\r\n\r\n"};
    }
    EXPECT_TRUE(head.contains("x-goog-if-generation-match: 10\r\n")) << head;
    EXPECT_FALSE(head.contains("If-Match: "));
    return ++gets == 1
             ? Respond("206 Partial Content", "AB", "x-goog-generation: 10\r\n")
             : Respond("206 Partial Content", "CD",
                       "x-goog-generation: 11\r\n");
  }};
  Bind(server);
  connection.context->RunFunctionInTransaction([&] {
    auto handle = Open("gs://bucket/file");
    EXPECT_EQ(handle->Stats().version_tag, "gcs-generation:10");
    char bytes[2];
    handle->Read(bytes, 2, 0);
    EXPECT_EQ(std::string_view(bytes, 2), "AB");
    EXPECT_THROW(handle->Read(bytes, 2, 2), duckdb::HTTPException);
    EXPECT_EQ(handle->Stats().version_tag, "gcs-generation:10");
  });
  EXPECT_EQ(gets, 2);
}

TEST_F(ObjectVersionTest, selection_and_conditions_are_independent) {
  Server server{[](const std::string& head, const std::string&) {
    const bool pinned = head.contains("/old?");
    if (pinned) {
      EXPECT_TRUE(head.contains("/old?generation=17 ")) << head;
    }
    EXPECT_FALSE(head.contains("x-goog-if-generation-match: "));
    EXPECT_FALSE(head.contains("If-Match: "));
    if (head.starts_with("HEAD ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: "
        "\"old\"\r\nx-goog-generation: 17\r\n\r\n"};
    }
    return Respond(
      "206 Partial Content", "AB",
      pinned ? "x-goog-generation: 17\r\n" : "x-goog-generation: 18\r\n");
  }};
  Bind(server);
  Execute("SET unsafe_disable_etag_checks = true");
  connection.context->RunFunctionInTransaction([&] {
    for (auto path :
         {"gs://bucket/unpinned", "gs://bucket/old?gcs_generation=17"}) {
      auto handle = Open(path);
      char bytes[2];
      handle->Read(bytes, 2, 0);
      handle->Read(bytes, 2, 2);
      EXPECT_EQ(std::string_view(bytes, 2), "AB");
    }
  });
  EXPECT_EQ(server.Requests(), 6);
}

TEST_F(ObjectVersionTest, malformed_generation_is_never_cached) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.contains("/conflicting ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nX-Goog-Generation: "
        "1\r\nx-goog-generation: 2\r\n\r\n"};
    }
    if (head.starts_with("HEAD ")) {
      if (head.contains("/bad-head ")) {
        return Reply{
          "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nx-goog-generation: "
          "0\r\n\r\n"};
      }
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nx-goog-generation: "
        "7\r\nX-Goog-Generation: 7\r\n\r\n"};
    }
    return Respond("206 Partial Content", "xx",
                   "x-goog-generation: invalid\r\n");
  }};
  Bind(server);
  connection.context->RunFunctionInTransaction([&] {
    EXPECT_THROW(Open("gs://bucket/conflicting"), duckdb::IOException);
    EXPECT_THROW(Open("gs://bucket/bad-head"), duckdb::InvalidInputException);
    auto handle = Open("gs://bucket/bad-get");
    char bytes[2] = {'a', 'b'};
    EXPECT_THROW(handle->Read(bytes, 2, 0), duckdb::InvalidInputException);
    EXPECT_EQ(std::string_view(bytes, 2), "ab");
  });
}

TEST_F(ObjectVersionTest, missing_generation_uses_the_original_etag) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"first\"\r\n\r\n"};
    }
    EXPECT_TRUE(head.contains("If-Match: \"first\"\r\n")) << head;
    EXPECT_FALSE(head.contains("x-goog-if-generation-match"));
    EXPECT_FALSE(head.contains("?versionId="));
    return Respond("206 Partial Content", "ok",
                   "x-amz-version-id: other\r\nx-goog-generation: 123\r\n");
  }};
  Bind(server);
  connection.context->RunFunctionInTransaction([&] {
    for (auto path : {"gs://bucket/file", "s3://bucket/file"}) {
      auto handle = Open(path);
      char bytes[2];
      handle->Read(bytes, 2, 0);
      handle->Read(bytes, 2, 2);
      EXPECT_EQ(handle->Stats().version_tag, "\"first\"");
    }
  });
  EXPECT_EQ(server.Requests(), 6);
}

TEST_F(ObjectVersionTest, full_download_reopens_with_bytes_and_metadata) {
  Server server{[](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.starts_with("GET /bucket/full "));
    EXPECT_FALSE(head.contains("Range: "));
    return Respond("200 OK", "data",
                   "x-goog-generation: 55\r\nETag: \"same\"\r\n");
  }};
  Bind(server);
  Execute("SET force_download = true");
  connection.context->RunFunctionInTransaction([&] {
    for (int i = 0; i < 2; ++i) {
      auto handle = Open("gs://bucket/full");
      EXPECT_EQ(handle->GetFileSize(), 4);
      EXPECT_EQ(handle->Stats().version_tag, "gcs-generation:55");
      char bytes[4];
      handle->Read(bytes, 4, 0);
      EXPECT_EQ(std::string_view(bytes, 4), "data");
    }
  });
  EXPECT_EQ(server.Requests(), 1);
}

TEST_F(ObjectVersionTest,
       cached_downloads_keep_the_original_generation_on_open_handles) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"same\"\r\n"
        "x-goog-generation: 10\r\nCache-Control: no-store\r\n\r\n"};
    }
    EXPECT_FALSE(head.contains("Range: "));
    return Respond("200 OK", "next",
                   "x-goog-generation: 11\r\nETag: \"same\"\r\n");
  }};
  Bind(server);
  for (bool unsafe : {false, true}) {
    Execute(unsafe ? "SET unsafe_disable_etag_checks = true"
                   : "SET unsafe_disable_etag_checks = false");
    connection.context->RunFunctionInTransaction([&] {
      duckdb::OpenFileInfo file{unsafe ? "gs://bucket/unsafe"
                                       : "gs://bucket/checked"};
      auto original = Open(file.path);
      file.extended_info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
      file.extended_info->options["force_full_download"] =
        duckdb::Value::BOOLEAN(true);
      auto current = fs.OpenFile(file,
                                 duckdb::FileFlags::FILE_FLAGS_READ |
                                   duckdb::FileFlags::FILE_FLAGS_DIRECT_IO,
                                 &opener);
      EXPECT_EQ(current->Stats().version_tag, "gcs-generation:11");
      char bytes[4] = {'x', 'x', 'x', 'x'};
      if (unsafe) {
        original->Read(bytes, 4, 0);
        EXPECT_EQ(std::string_view(bytes, 4), "next");
      } else {
        EXPECT_THROW(original->Read(bytes, 4, 0), duckdb::HTTPException);
        EXPECT_EQ(std::string_view(bytes, 4), "xxxx");
      }
      EXPECT_EQ(original->Stats().version_tag, "gcs-generation:10");
      current->Read(bytes, 4, 0);
      EXPECT_EQ(std::string_view(bytes, 4), "next");
    });
  }
  EXPECT_EQ(server.Requests(), 4);
}

TEST_F(ObjectVersionTest,
       explicit_versions_apply_to_every_read_and_forbid_mutations) {
  Server server{[](const std::string& head, const std::string&) {
    const bool gcs = head.contains("/gcs?");
    EXPECT_TRUE(
      head.contains(gcs ? "/gcs?generation=12 " : "/s3?versionId=v%2F1 "))
      << head;
    EXPECT_FALSE(head.contains("If-Match: "));
    EXPECT_FALSE(head.contains("x-goog-if-generation-match"));
    if (head.starts_with("HEAD ")) {
      return Reply{
        "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"first\"\r\n\r\n"};
    }
    return Respond("206 Partial Content", "ok");
  }};
  Bind(server);
  connection.context->RunFunctionInTransaction([&] {
    for (auto path : {"gs://bucket/gcs?gcs_generation=12",
                      "s3://bucket/s3?s3_version_id=v%2F1"}) {
      auto handle = Open(path);
      char bytes[2];
      handle->Read(bytes, 2, 0);
      handle->Read(bytes, 2, 2);
      EXPECT_THROW(fs.RemoveFile(path, &opener),
                   duckdb::NotImplementedException);
      EXPECT_THROW(
        fs.OpenFile(path, duckdb::FileFlags::FILE_FLAGS_WRITE, &opener),
        duckdb::NotImplementedException);
    }
  });
  EXPECT_EQ(server.Requests(), 6);
}

}  // namespace
}  // namespace irs::httpfs::tests
