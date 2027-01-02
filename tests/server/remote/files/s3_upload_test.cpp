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
#include <absl/synchronization/notification.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "server/remote/files/upload.hpp"
#include "server/session/connection.hpp"
#include "tests/server/remote/files/remote_file_test_helpers.hpp"

namespace irs::httpfs::tests {
namespace {

using http::test::Reply;
using http::test::Server;

constexpr auto kStarted =
  "<s:InitiateMultipartUploadResult xmlns:s='urn:s3'>"
  "<s:UploadId>a&amp;b/c+</s:UploadId></s:InitiateMultipartUploadResult>";
constexpr auto kCompleted =
  "<CompleteMultipartUploadResult><ETag>&quot;done&quot;</ETag></"
  "CompleteMultipartUploadResult>";
constexpr auto kFailure =
  "<Error><Code>Denied</Code><Message>no access</Message></Error>";

struct UploadServer {
  Reply Serve(const std::string& head, const std::string& body) {
    std::lock_guard lock{mutex};
    if (head.starts_with("PUT /base/bucket/key ")) {
      EXPECT_TRUE(head.contains("Content-Type: application/octet-stream\r\n"));
      puts.push_back(body);
      return deny_put ? Respond("400 Bad Request", kFailure)
                      : Respond("200 OK", "", "ETag: \"done\"\r\n");
    }
    if (head.contains("?uploads= ")) {
      EXPECT_TRUE(head.starts_with("POST "));
      EXPECT_TRUE(head.contains("Content-Type: application/octet-stream\r\n"));
      ++starts;
      return start;
    }
    EXPECT_TRUE(head.contains("uploadId=a%26b%2Fc%2B ")) << head;
    if (head.starts_with("DELETE ")) {
      ++aborts;
      if (drop_abort) {
        return {.close = true};
      }
      return deny_abort ? Respond("400 Bad Request", kFailure)
                        : Respond("204 No Content", "");
    }
    if (head.starts_with("POST ")) {
      ++finishes;
      completion = body;
      if (transient && finishes == 1) {
        return Respond("503 Service Unavailable",
                       "<Error><Code>SlowDown</Code></Error>");
      }
      return finish;
    }
    EXPECT_TRUE(head.starts_with("PUT "));
    parts.push_back(body);
    EXPECT_TRUE(head.contains(absl::StrCat("?partNumber=", parts.size(), "&")))
      << head;
    return Respond("200 OK", "",
                   empty_etag ? "ETag:\r\n" : "ETag: part&<x>\r\n");
  }

  std::mutex mutex;
  std::vector<std::string> puts;
  std::vector<std::string> parts;
  std::string completion;
  Reply start = Respond("200 OK", kStarted);
  Reply finish = Respond("200 OK", kCompleted);
  int starts = 0;
  int finishes = 0;
  int aborts = 0;
  bool empty_etag = false;
  bool deny_abort = false;
  bool drop_abort = false;
  bool deny_put = false;
  bool transient = false;
  Server server{[this](const std::string& head, const std::string& body) {
    return Serve(head, body);
  }};
};

struct S3UploadTest : testing::Test {
  static void Write(Upload& upload, std::string_view bytes, uint64_t offset) {
    upload
      .Write(reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()),
             bytes.size(), offset, {}, nullptr)
      .Finish();
  }

  static std::string Error(auto operation) {
    try {
      operation();
      ADD_FAILURE() << "Expected upload failure";
      return {};
    } catch (const std::exception& ex) {
      return irs::pg::ToSqlError(ex).errmsg;
    }
  }

  duckdb::Connection connection;
  duckdb::BufferManager& buffers =
    duckdb::BufferManager::GetBufferManager(*connection.context);
  UploadConfig config{.max_file_size = 24,
                      .max_parts = 6,
                      .parts_in_flight = 1,
                      .initial_part_size = 4,
                      .maximum_part_size = 16};
  std::shared_ptr<QueryState> query = std::make_shared<QueryState>();
};

TEST_F(S3UploadTest, a_full_first_part_stays_buffered_until_more_bytes_arrive) {
  for (auto bytes : {"", "abc", "abcd"}) {
    UploadServer mock;
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    Write(upload, bytes, 0);
    EXPECT_EQ(mock.server.Requests(), 0);
    EXPECT_EQ(upload.Finalize(), "\"done\"");
    EXPECT_TRUE(upload.Finalize().empty());
    EXPECT_FALSE(upload.Abort());
    std::lock_guard lock{mock.mutex};
    EXPECT_EQ(mock.puts, std::vector<std::string>{bytes});
    EXPECT_EQ(mock.starts, 0);
  }
}

TEST_F(S3UploadTest, fixed_parts_follow_offsets_across_fragmented_writes) {
  for (const auto& writes : {std::vector<std::string>{"abcdefghij"},
                             {"abcd", "efgh", "ij"},
                             {"a", "bcdefghi", "j"},
                             {"ab", "c", "d", "ef", "ghij"}}) {
    UploadServer mock;
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    uint64_t offset = 0;
    for (const auto& piece : writes) {
      Write(upload, piece, offset);
      offset += piece.size();
    }
    EXPECT_EQ(upload.Finalize(), "\"done\"");
    std::lock_guard lock{mock.mutex};
    EXPECT_EQ(mock.parts, (std::vector<std::string>{"abcd", "efgh", "ij"}));
    EXPECT_EQ(mock.starts, 1);
    EXPECT_EQ(mock.finishes, 1);
    EXPECT_EQ(mock.aborts, 0);
    EXPECT_TRUE(mock.completion.contains("<ETag>part&amp;&lt;x&gt;</ETag>"));
    EXPECT_TRUE(mock.completion.contains("<PartNumber>3</PartNumber>"));
  }
}

TEST_F(S3UploadTest, adaptive_direct_parts_stop_at_the_provider_maximum) {
  UploadServer mock;
  config.growth_interval = 1;
  Upload upload{LocalStore(mock.server), "key", buffers, config, query};
  Write(upload, "abcdefghijklmnopqrstuvwx", 0);
  EXPECT_EQ(upload.Finalize(), "\"done\"");
  std::lock_guard lock{mock.mutex};
  EXPECT_EQ(mock.parts,
            (std::vector<std::string>{"abcdefghijklmnop", "qrstuvwx"}));
}

TEST_F(S3UploadTest, abort_and_destruction_do_not_publish_buffered_data) {
  UploadServer mock;
  for (auto bytes : {"", "abcd"}) {
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    Write(upload, bytes, 0);
    EXPECT_TRUE(upload.Abort());
    EXPECT_TRUE(upload.Abort());
    EXPECT_TRUE(Error([&] { upload.Finalize(); }).contains("aborted"));
  }
  {
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    Write(upload, "abc", 0);
  }
  EXPECT_EQ(mock.server.Requests(), 0);
}

TEST_F(S3UploadTest, abort_detaches_the_upload_even_when_cleanup_fails) {
  for (bool fail : {false, true}) {
    UploadServer mock{.deny_abort = fail};
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    Write(upload, "abcde", 0);
    if (fail) {
      EXPECT_TRUE(Error([&] { upload.Abort(); }).contains("Denied"));
    } else {
      EXPECT_TRUE(upload.Abort());
    }
    EXPECT_TRUE(upload.Abort());
    std::lock_guard lock{mock.mutex};
    EXPECT_EQ(mock.starts, 1);
    EXPECT_EQ(mock.aborts, 1);
    EXPECT_EQ(mock.finishes, 0);
  }
}

TEST_F(S3UploadTest, an_abort_without_an_answer_is_the_last_one_of_its_query) {
  for (bool drop : {false, true}) {
    query = std::make_shared<QueryState>();
    for (bool is_first : {true, false}) {
      UploadServer mock{.deny_abort = !drop, .drop_abort = drop};
      Upload upload{LocalStore(mock.server), "key", buffers, config, query};
      Write(upload, "abcde", 0);
      const auto error = Error([&] { upload.Abort(); });
      const bool is_sent = is_first || !drop;
      EXPECT_NE(error.contains("did not answer the abort of another upload"),
                is_sent)
        << error;
      std::lock_guard lock{mock.mutex};
      EXPECT_EQ(mock.starts, 1);
      EXPECT_EQ(mock.aborts != 0, is_sent);
    }
  }
}

TEST_F(S3UploadTest, limits_and_duplicate_offsets_fail_without_publishing) {
  for (bool started : {false, true}) {
    UploadServer mock;
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    if (started) {
      Write(upload, "abcde", 0);
    }
    const auto failure =
      Error([&] { Write(upload, std::string(25, 'x'), started ? 5 : 0); });
    EXPECT_TRUE(failure.contains("maximum file size")) << failure;
    EXPECT_EQ(Error([&] { upload.Finalize(); }), failure);
    std::lock_guard lock{mock.mutex};
    EXPECT_EQ(mock.aborts, started ? 1 : 0);
    EXPECT_EQ(mock.starts, started ? 1 : 0);
    EXPECT_TRUE(mock.puts.empty());
  }
  UploadServer mock;
  Upload upload{LocalStore(mock.server), "key", buffers, config, query};
  Write(upload, "abcde", 0);
  const auto error = Error([&] { Write(upload, "x", 0); });
  EXPECT_TRUE(error.contains("sequential")) << error;
  EXPECT_EQ(Error([&] { upload.Finalize(); }), error);
  std::lock_guard lock{mock.mutex};
  EXPECT_EQ(mock.aborts, 1);
}

TEST_F(S3UploadTest, primary_and_abort_failures_are_stable) {
  for (bool fail_abort : {false, true}) {
    UploadServer mock{.empty_etag = true, .deny_abort = fail_abort};
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    const auto error = Error([&] { Write(upload, "abcde", 0); });
    EXPECT_TRUE(error.contains("Unexpected response")) << error;
    EXPECT_EQ(error.contains("Failed to abort"), fail_abort);
    EXPECT_EQ(Error([&] { Write(upload, "a", 5); }), error);
    EXPECT_EQ(Error([&] { upload.Finalize(); }), error);
    std::lock_guard lock{mock.mutex};
    EXPECT_EQ(mock.aborts, 1);
  }
}

TEST_F(S3UploadTest, a_failed_single_put_is_not_replayed) {
  UploadServer mock{.deny_put = true};
  Upload upload{LocalStore(mock.server), "key", buffers, config, query};
  Write(upload, "abc", 0);
  const auto error = Error([&] { upload.Finalize(); });
  EXPECT_TRUE(error.contains("Denied")) << error;
  EXPECT_EQ(Error([&] { upload.Finalize(); }), error);
  EXPECT_EQ(mock.server.Requests(), 1);
}

TEST_F(S3UploadTest, ambiguous_initialization_has_no_upload_id_to_abort) {
  for (const auto& response :
       {Respond("200 OK", ""),
        Respond("200 OK", "<InitiateMultipartUploadResult>"),
        Respond("200 OK", "<Unknown><UploadId>id</UploadId></Unknown>"),
        Reply{"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n", true},
        Reply{.close = true}}) {
    UploadServer mock{.start = response};
    Upload upload{LocalStore(mock.server), "key", buffers, config, query};
    const auto error = Error([&] { Write(upload, "abcde", 0); });
    EXPECT_TRUE(error.contains("not retried")) << error;
    EXPECT_EQ(Error([&] { upload.Finalize(); }), error);
    EXPECT_EQ(mock.server.Requests(), 1);
  }
}

TEST_F(S3UploadTest,
       ambiguous_completion_never_aborts_a_possibly_published_object) {
  struct Case {
    Reply response;
    bool transient = false;
    bool definite = false;
  };
  const Reply truncated{
    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 1\r\n\r\n", true};
  for (const auto& [response, transient, definite] :
       {Case{Respond("200 OK", "")},
        Case{Respond("200 OK", "<CompleteMultipartUploadResult>")},
        Case{Respond("200 OK", "<Unknown/>")}, Case{truncated},
        Case{truncated, true}, Case{Reply{.close = true}},
        Case{Reply{.close = true}, true},
        Case{Respond("200 OK", kFailure), false, true}}) {
    UploadServer mock{.finish = response, .transient = transient};
    Upload upload{LocalStore(mock.server, 1), "key", buffers, config, query};
    Write(upload, "abcde", 0);
    const auto error = Error([&] { upload.Finalize(); });
    EXPECT_EQ(Error([&] { upload.Finalize(); }), error);
    std::lock_guard lock{mock.mutex};
    EXPECT_TRUE(error.contains(definite ? "Denied" : "not retried")) << error;
    EXPECT_EQ(mock.aborts, definite ? 1 : 0);
    EXPECT_EQ(mock.finishes, transient ? 2 : 1);
  }
}

TEST_F(S3UploadTest, abort_waits_for_an_active_part) {
  absl::Notification started;
  absl::Notification release;
  absl::Notification aborting;
  std::atomic<int> aborts = 0;
  Server server{[&](const std::string& head, const std::string&) {
    if (head.contains("?uploads=")) {
      return Respond("200 OK", kStarted);
    }
    if (head.starts_with("DELETE ")) {
      EXPECT_TRUE(release.HasBeenNotified());
      ++aborts;
      return Respond("204 No Content", "");
    }
    started.Notify();
    release.WaitForNotification();
    return Respond("200 OK", "", "ETag: part\r\n");
  }};
  Upload upload{LocalStore(server), "key", buffers, config, query};
  std::jthread writer{[&] { EXPECT_NO_THROW(Write(upload, "abcde", 0)); }};
  started.WaitForNotification();
  std::jthread abort{[&] {
    aborting.Notify();
    EXPECT_TRUE(upload.Abort());
  }};
  aborting.WaitForNotification();
  EXPECT_EQ(aborts, 0);
  release.Notify();
  writer.join();
  abort.join();
  EXPECT_EQ(aborts, 1);
}

}  // namespace
}  // namespace irs::httpfs::tests
