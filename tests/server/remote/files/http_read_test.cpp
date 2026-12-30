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

#include <array>
#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/remote/files/http_exception.hpp"
#include "server/remote/files/http_file_system.hpp"
#include "tests/iresearch/utils/system/environment.hpp"
#include "tests/server/remote/files/remote_file_test_helpers.hpp"

namespace irs::httpfs::tests {
namespace {

using http::test::Reply;
using http::test::Server;

using duckdb::FileFlags;
constexpr std::string_view kTag = "ETag: \"id\"\r\n";

Reply Head(std::string_view headers = kTag) {
  return {
    absl::StrCat("HTTP/1.1 200 OK\r\nContent-Length: 8\r\n", headers, "\r\n")};
}

TEST(HttpReadTest, positional_reads_leave_the_sequential_cursor_unchanged) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Head("ETag: \"id\"\r\nAccept-Ranges: bytes\r\n");
    }
    EXPECT_TRUE(head.contains("If-Match: \"id\"\r\n")) << head;
    if (head.contains("Range: bytes=0-1\r\n")) {
      return Respond("206 Partial Content", "ab");
    }
    if (head.contains("Range: bytes=5-7\r\n")) {
      return Respond("206 Partial Content", "fgh");
    }
    EXPECT_TRUE(head.contains("Range: bytes=2-4\r\n")) << head;
    return Respond("206 Partial Content", "cde");
  }};
  HttpFileSystem fs;
  auto handle =
    fs.OpenFile(server.Url("/read"), FileFlags::FILE_FLAGS_READ |
                                       FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
  std::array<char, 3> buffer;
  ASSERT_EQ(handle->Read(buffer.data(), 2), 2);
  EXPECT_EQ(std::string_view(buffer.data(), 2), "ab");
  std::array<char, 3> other;
  std::jthread reader{[&] { handle->Read(other.data(), 3, 5); }};
  handle->Read(buffer.data(), 3, 2);
  reader.join();
  EXPECT_EQ(std::string_view(other.data(), 3), "fgh");
  EXPECT_EQ(std::string_view(buffer.data(), 3), "cde");
  EXPECT_EQ(handle->SeekPosition(), 2);
  EXPECT_EQ(handle->Read(buffer.data(), 3), 3);
  EXPECT_EQ(std::string_view(buffer.data(), 3), "cde");
  EXPECT_EQ(handle->Read(buffer.data(), 3), 3);
  EXPECT_EQ(std::string_view(buffer.data(), 3), "fgh");
  EXPECT_EQ(handle->Read(buffer.data(), 3), 0);
  EXPECT_EQ(handle->SeekPosition(), 8);
  EXPECT_EQ(server.Requests(), 6);
}

TEST(HttpReadTest, only_strong_entity_tags_become_conditions) {
  for (const std::string_view tag :
       {"\"id\"", "\"\"", "W/\"weak\"", "unquoted", "\"with space\"", ""}) {
    Server server{[&](const std::string& head, const std::string&) {
      if (head.starts_with("HEAD ")) {
        return Head(absl::StrCat(
          "ETag: ", tag,
          "\r\nx-amz-version-id: id\r\nx-goog-generation: 77\r\n"));
      }
      EXPECT_EQ(head.contains("If-Match: "), tag == "\"id\"" || tag == "\"\"")
        << head;
      EXPECT_FALSE(head.contains("x-goog-if-generation-match"));
      EXPECT_TRUE(head.starts_with("GET /obj HTTP/1.1"));
      return Respond("206 Partial Content", "ab");
    }};
    HttpFileSystem fs;
    auto handle = fs.OpenFile(server.Url("/obj"), FileFlags::FILE_FLAGS_READ);
    char bytes[2];
    handle->Read(bytes, 2, 0);
    EXPECT_EQ(std::string_view(bytes, 2), "ab");
  }
}

TEST(HttpReadTest, failed_precondition_does_not_move_the_cursor) {
  std::atomic<int> gets = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Head();
    }
    EXPECT_TRUE(head.contains("Range: bytes=2-3\r\n"));
    EXPECT_TRUE(head.contains("If-Match: \"id\"\r\n"));
    return ++gets == 1 ? Respond("412 Precondition Failed", "")
                       : Respond("206 Partial Content", "cd");
  }};
  HttpFileSystem fs;
  auto handle =
    fs.OpenFile(server.Url("/condition"), FileFlags::FILE_FLAGS_READ);
  handle->Seek(2);
  char bytes[2];
  EXPECT_THROW(handle->Read(bytes, 2), duckdb::HTTPException);
  EXPECT_EQ(gets, 1);
  EXPECT_EQ(handle->SeekPosition(), 2);
  EXPECT_EQ(handle->Read(bytes, 2), 2);
  EXPECT_EQ(std::string_view(bytes, 2), "cd");
  EXPECT_EQ(handle->SeekPosition(), 4);
}

TEST(HttpReadTest, range_conditions_survive_transport_retries) {
  std::atomic<int> gets = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Head();
    }
    EXPECT_TRUE(head.contains("Range: bytes=3-5\r\n"));
    EXPECT_TRUE(head.contains("If-Match: \"id\"\r\n"));
    if (++gets == 1) {
      return Reply{.close = true};
    }
    return Respond("206 Partial Content", "def");
  }};
  HttpFileSystem fs;
  auto handle = fs.OpenFile(server.Url("/retry"), FileFlags::FILE_FLAGS_READ);
  char bytes[3];
  handle->Read(bytes, 3, 3);
  EXPECT_EQ(std::string_view(bytes, 3), "def");
  EXPECT_EQ(gets, 2);
}

TEST(HttpReadTest, rejects_a_truncated_range) {
  Server server{[](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Head();
    }
    return Reply{
      "HTTP/1.1 206 Partial Content\r\nTransfer-Encoding: "
      "chunked\r\n\r\n2\r\nab\r\n0\r\n\r\n"};
  }};
  HttpFileSystem fs;
  auto handle = fs.OpenFile(server.Url("/short"), FileFlags::FILE_FLAGS_READ);
  char bytes[4];
  EXPECT_THROW(handle->Read(bytes, 4), duckdb::IOException);
  EXPECT_EQ(handle->SeekPosition(), 0);
}

TEST(HttpReadTest, readers_share_one_fallback_and_retain_the_condition) {
  std::atomic<int> ranges = 0;
  std::atomic<int> downloads = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.starts_with("HEAD ")) {
      return Head();
    }
    EXPECT_TRUE(head.contains("If-Match: \"id\"\r\n"));
    if (head.contains("Range: ")) {
      ++ranges;
      return Respond("200 OK", "abcdefgh");
    }
    ++downloads;
    return Reply{
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: "
      "chunked\r\n\r\n8\r\nabcdefgh\r\n0\r\n\r\n"};
  }};
  HttpFileSystem fs;
  auto handle =
    fs.OpenFile(server.Url("/whole"), FileFlags::FILE_FLAGS_READ |
                                        FileFlags::FILE_FLAGS_PARALLEL_ACCESS);
  std::array<char, 2> first;
  std::array<char, 2> last;
  std::jthread reader{[&] { handle->Read(last.data(), 2, 6); }};
  handle->Read(first.data(), 2, 0);
  reader.join();
  EXPECT_EQ(std::string_view(last.data(), 2), "gh");
  EXPECT_EQ(std::string_view(first.data(), 2), "ab");
  EXPECT_EQ(handle->Read(first.data(), 2), 2);
  EXPECT_EQ(std::string_view(first.data(), 2), "ab");
  EXPECT_EQ(ranges, 1);
  EXPECT_EQ(downloads, 1);
}

TEST(HttpReadTest, fallback_rejects_a_changed_length) {
  for (auto contents : {"short", "longer than eight"}) {
    Server server{[&](const std::string& head, const std::string&) {
      if (head.starts_with("HEAD ")) {
        return Head();
      }
      return Respond("200 OK", contents);
    }};
    HttpFileSystem fs;
    auto handle =
      fs.OpenFile(server.Url("/length"), FileFlags::FILE_FLAGS_READ);
    char bytes[2];
    EXPECT_THROW(handle->Read(bytes, 2), duckdb::HTTPException);
    EXPECT_EQ(handle->SeekPosition(), 0);
  }
}

TEST(HttpReadTest, metadata_freshness_and_query_lifetime) {
  QueryState query;
  MetadataCache global{true};
  const std::string path = "https://example.test/file";
  ObjectMeta expired{.size = 9, .valid_until = duckdb::timestamp_t{1}};
  query.metadata.Insert(path, expired);
  global.Insert(path, expired);
  ObjectMeta current;
  EXPECT_FALSE(query.metadata.Find(path, current));
  EXPECT_TRUE(global.Find(path, current));
  EXPECT_EQ(current.size, 9);
  query.metadata.Insert(path, {.size = 12});
  EXPECT_TRUE(query.metadata.Find(path, current));
  EXPECT_EQ(current.size, 12);
  const auto file = query.File(path);
  EXPECT_EQ(query.File(path), file);
  query.QueryEnd();
  EXPECT_NE(query.File(path), file);
  EXPECT_FALSE(query.metadata.Find(path, current));
  EXPECT_TRUE(global.Find(path, current));
  global.Erase(path);
  EXPECT_FALSE(global.Find(path, current));
}

TEST(HttpReadTest, repeated_cache_headers_are_all_considered) {
  const auto check = [](std::string_view first, std::string_view second) {
    std::string data;
    std::vector<http::Headers::Range> fields;
    for (auto value : {first, second}) {
      const auto offset = static_cast<uint32_t>(data.size());
      data += "Cache-Control";
      fields.push_back(
        {offset, 13, offset + 13, static_cast<uint32_t>(value.size())});
      data += value;
    }
    return FreshUntil({data.data(), fields},
                      duckdb::Timestamp::GetCurrentTimestamp(), {});
  };
  const auto future = check("public", "max-age=3600");
  ASSERT_TRUE(future);
  EXPECT_GT(*future, duckdb::Timestamp::GetCurrentTimestamp());
  for (auto value : {"no-cache", "no-store", "private", "max-age=3600"}) {
    EXPECT_EQ(check("max-age=3600", value), duckdb::timestamp_t::ninfinity());
  }
}

TEST(HttpReadTest, hugging_face_paths_and_incomplete_entries) {
  std::vector<std::string> files;
  std::vector<std::string> directories;
  HfFileSystem::ParseListing(R"([{"type":"file","path":"folder/file.parquet"},
    {"type":"directory","path":"folder/nested"},{"type":"file","path":"folder/a\"b\\c.parquet"}])",
                             files, directories);
  EXPECT_EQ(files, (std::vector<std::string>{"/folder/file.parquet",
                                             "/folder/a\"b\\c.parquet"}));
  EXPECT_EQ(directories, std::vector<std::string>{"/folder/nested"});
  for (auto listing : {R"([{"type":"file"}])", R"([{"path":"file"}])",
                       R"([{"type":"file","path":1}])",
                       R"([{"type":"unknown","path":"file"}])", "{}", "bad"}) {
    EXPECT_THROW(HfFileSystem::ParseListing(listing, files, directories),
                 duckdb::IOException);
  }
}

TEST(HttpReadTest, hugging_face_listing_retains_status_and_body) {
  Server server{[](const std::string&, const std::string&) {
    return Respond("400 Bad Request", "bad listing",
                   "X-Request-Id: listing\r\n");
  }};
  ::tests::Environment environment;
  environment.Set("HF_ENDPOINT", server.Url(""));
  HfFileSystem fs;
  try {
    fs.Glob("hf://datasets/owner/repo/data/*.csv", nullptr);
    FAIL();
  } catch (const duckdb::HTTPException& ex) {
    const duckdb::ErrorData error{ex};
    EXPECT_EQ(error.ExtraInfo().at("status_code"), "400");
    EXPECT_EQ(error.ExtraInfo().at("response_body"), "bad listing");
    EXPECT_TRUE(error.RawMessage().contains("HTTP GET error listing"));
  }
  EXPECT_EQ(server.Requests(), 1);
}

}  // namespace
}  // namespace irs::httpfs::tests
