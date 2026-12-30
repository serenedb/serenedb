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
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/remote/cloud/xml_reader.hpp"
#include "server/remote/files/glob.hpp"
#include "server/remote/files/http_exception.hpp"
#include "server/session/connection.hpp"
#include "server/session/file_opener.hpp"
#include "tests/server/remote/files/remote_file_test_helpers.hpp"

namespace irs::httpfs::tests {
namespace {

using http::test::Server;

constexpr auto kListing =
  "<ListBucketResult><Contents><Key>file</Key></Contents></ListBucketResult>";
constexpr auto kTimeout = "<Error><Code>RequestTimeout</Code></Error>";
constexpr auto kThrottle = "<Error><Code>SlowDown</Code></Error>";

TEST(S3ResponseTest, list_counts_only_throttled_retries_of_this_request) {
  for (const auto [throttled, timeouts] :
       {std::pair{0, 0}, std::pair{1, 0}, std::pair{2, 0}, std::pair{0, 1},
        std::pair{1, 1}}) {
    std::atomic<int> calls = 0;
    Server server{[&](const std::string&, const std::string&) {
      const auto i = calls++;
      if (i < throttled) {
        return Respond("503 Service Unavailable", kThrottle);
      }
      if (i < throttled + timeouts) {
        return Respond("400 Bad Request", kTimeout);
      }
      return Respond("200 OK", kListing);
    }};
    auto store = LocalStore(server, 2);
    ListPage page;
    store->List("", false, "", 0, page);
    EXPECT_EQ(server.Requests(), throttled + timeouts + 1);
    ASSERT_EQ(page.objects.size(), 1);
    EXPECT_EQ(page.throttled, throttled);
    store->List("", false, "", 0, page);
    EXPECT_EQ(page.throttled, 0);
  }
}

struct S3ListingTest : testing::Test {
  void Execute(std::string_view sql) {
    auto result = connection.Query(sql);
    result->Complete();
    result->ThrowIfError();
  }

  void TearDown() final {
    Execute("RESET async_threads");
    Execute("RESET s3_list_concurrency");
  }

  http::test::Reply List(std::string_view head) {
    if (!head.contains("delimiter=")) {
      std::string page = "<ListBucketResult>";
      for (int i = 0; i < 101; ++i) {
        absl::StrAppend(&page, "<Contents><Key>a/", i, "</Key></Contents>");
      }
      page +=
        "<NextContinuationToken>more</NextContinuationToken></"
        "ListBucketResult>";
      return Respond("200 OK", page);
    }
    if (head.contains("prefix= ")) {
      std::string page = "<ListBucketResult>";
      for (char prefix : std::string_view{"abcdefghi"}) {
        page += "<CommonPrefixes><Prefix>";
        page += prefix;
        page += "/</Prefix></CommonPrefixes>";
      }
      page += "</ListBucketResult>";
      return Respond("200 OK", page);
    }
    const auto offset = head.find("prefix=");
    EXPECT_NE(offset, std::string_view::npos);
    const auto prefix = head.substr(offset + 7, 1);
    if (prefix == "a" && attempts++ < failures) {
      return Respond("503 Service Unavailable", kThrottle);
    }
    ++listed;
    return Respond("200 OK",
                   absl::StrCat("<ListBucketResult><Contents><Key>", prefix,
                                "/file</Key></Contents></ListBucketResult>"));
  }

  duckdb::Connection connection;
  sdb::ConnectionFileOpener opener{*connection.context};
  std::atomic<int> listed = 0;
  std::atomic<int> attempts = 0;
  int failures = 0;
};

TEST_F(S3ListingTest,
       prefetch_respects_scheduler_and_listing_limits_then_adapts) {
  struct Case {
    int threads;
    int limit;
    int initial;
  };
  for (const auto& [threads, limit, initial] :
       {Case{0, 4, 1}, Case{3, 1, 1}, Case{1, 4, 2}, Case{3, 2, 2},
        Case{3, 4, 4}}) {
    Execute(absl::StrCat("SET async_threads = ", threads));
    Execute(absl::StrCat("SET s3_list_concurrency = ", limit));
    listed = 0;
    attempts = 0;
    failures = 1;
    Server server{
      [&](const std::string& head, const std::string&) { return List(head); }};
    connection.context->RunFunctionInTransaction([&] {
      ListingGlob glob{{LocalStore(server), "s3://bucket/"}, "*/*", &opener};
      duckdb::MultiFileListScanData cursor;
      glob.InitializeScan(cursor);
      duckdb::OpenFileInfo file;
      const auto reduced = std::max(initial / 2, 1);
      for (int i = 0; i <= initial + reduced; ++i) {
        ASSERT_TRUE(glob.Scan(cursor, file));
        if (i == 0) {
          EXPECT_EQ(file.path, "s3://bucket/a/file");
          EXPECT_EQ(listed, initial);
          EXPECT_EQ(attempts, 2);
        } else if (i == initial) {
          EXPECT_EQ(listed, initial + reduced);
        } else if (i == initial + reduced) {
          EXPECT_EQ(listed, initial + reduced + std::min(initial, reduced + 1));
        }
      }
    });
  }
}

TEST_F(S3ListingTest, a_throttled_parallel_prefix_is_reissued_once) {
  Execute("SET async_threads = 1");
  Execute("SET s3_list_concurrency = 2");
  for (int count : {6, 12}) {
    failures = count;
    attempts = 0;
    Server server{
      [&](const std::string& head, const std::string&) { return List(head); }};
    connection.context->RunFunctionInTransaction([&] {
      ListingGlob glob{{LocalStore(server), "s3://bucket/"}, "*/*", &opener};
      if (count == 6) {
        EXPECT_EQ(glob.GetFirstFile().path, "s3://bucket/a/file");
        EXPECT_EQ(attempts, 7);
      } else {
        EXPECT_THROW(glob.GetFirstFile(), duckdb::HTTPException);
        EXPECT_EQ(attempts, 12);
      }
    });
  }
}

TEST_F(S3ListingTest, a_question_mark_before_an_asterisk_matches_a_character) {
  Server server{[](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.contains("prefix=a ")) << head;
    std::string page = "<ListBucketResult>";
    for (const std::string_view key :
         {"a1/x1.csv", "a1/y1.csv", "a12/x2.csv", "a?/x3.csv"}) {
      absl::StrAppend(&page, "<Contents><Key>", key, "</Key></Contents>");
    }
    return Respond("200 OK", absl::StrCat(page, "</ListBucketResult>"));
  }};
  connection.context->RunFunctionInTransaction([&] {
    const ListingGlob glob{
      {LocalStore(server), "s3://bucket/"}, "a?/x*.csv", &opener};
    std::vector<std::string> paths;
    for (const auto& file : glob.GetAllFiles()) {
      paths.push_back(file.path);
    }
    EXPECT_EQ(paths, (std::vector<std::string>{"s3://bucket/a1/x1.csv",
                                               "s3://bucket/a?/x3.csv"}));
  });
}

TEST(S3ResponseTest, malformed_success_and_status_share_list_retry_budget) {
  for (bool throttle : {false, true}) {
    std::atomic<int> calls = 0;
    Server server{[&](const std::string&, const std::string&) {
      switch (calls++) {
        case 0:
          return throttle ? Respond("503 Service Unavailable", kThrottle)
                          : Respond("400 Bad Request", kTimeout);
        case 1:
          return Respond("200 OK", "<ListBucketResult>");
        default:
          return Respond("200 OK", kListing);
      }
    }};
    auto store = LocalStore(server, 1);
    ListPage page;
    EXPECT_THROW(store->List("", false, "", 0, page), duckdb::IOException);
    EXPECT_EQ(server.Requests(), 2);
  }
}

TEST(S3ResponseTest, query_deadline_cancels_the_wait_after_malformed_pages) {
  duckdb::Connection connection;
  const auto account = connection.context->GetSchedulerAccount();
  duckdb::TaskScheduler::InterruptScope scope{account};
  std::atomic<int> calls = 0;
  Server server{[&](const std::string&, const std::string&) {
    if (++calls == 2) {
      account->interrupts.SetDeadline(0);
    }
    return Respond("200 OK", "<ListBucketResult>");
  }};
  auto store = LocalStore(server, 2);
  store->MutableOptions().retry_wait = std::chrono::milliseconds{1};
  ListPage page;
  EXPECT_THROW(store->List("", false, "", 0, page), duckdb::InterruptException);
  account->interrupts.SetDeadline({});
  EXPECT_EQ(server.Requests(), 2);
}

TEST(S3ResponseTest, malformed_pages_repeat_the_same_request) {
  std::atomic<int> calls = 0;
  Server server{[&](const std::string& head, const std::string&) {
    EXPECT_TRUE(head.starts_with(
      "GET "
      "/base/bucket/"
      "?continuation-token=x%2By%2Fz&delimiter=%2F&encoding-type=url&list-type="
      "2&max-keys=7&prefix=a%2Fb HTTP/1.1"));
    if (++calls == 1) {
      return Respond("200 OK",
                     "<ListBucketResult><Contents><Key>stale</Key></Contents>");
    }
    return Respond("200 OK", R"(<s:ListBucketResult xmlns:s="urn:store">
      <s:Contents><s:Key>a%2Fb%2B%20c</s:Key><s:ETag>&quot;id&quot;</s:ETag>
      <s:Size>24</s:Size><s:LastModified>2024-01-02T03:04:05Z</s:LastModified></s:Contents>
      <s:CommonPrefixes><s:Prefix>a%2Fb%2F</s:Prefix></s:CommonPrefixes>
      <s:NextContinuationToken>next&amp;<![CDATA[<3>]]></s:NextContinuationToken></s:ListBucketResult>)");
  }};
  auto store = LocalStore(server, 1);
  ListPage page;
  store->List("a/b", true, "x+y/z", 7, page);
  EXPECT_EQ(server.Requests(), 2);
  ASSERT_EQ(page.objects.size(), 1);
  EXPECT_EQ(page.objects[0].key, "a/b+ c");
  EXPECT_EQ(page.objects[0].etag, "\"id\"");
  EXPECT_EQ(page.objects[0].size, 24);
  EXPECT_EQ(page.prefixes, std::vector<std::string>{"a/b/"});
  EXPECT_EQ(page.token, "next&<3>");
}

TEST(S3ResponseTest, retries_stop_at_the_limit) {
  for (uint32_t retries : {0, 2}) {
    for (auto status : {"400 Bad Request", "200 OK"}) {
      Server server{[&](const std::string&, const std::string&) {
        return Respond(status, kTimeout);
      }};
      auto store = LocalStore(server, retries);
      ListPage page;
      EXPECT_THROW(store->List("", false, "", 0, page), duckdb::Exception);
      EXPECT_EQ(server.Requests(), retries + 1);
    }
  }
}

TEST(S3ResponseTest, generic_or_malformed_bad_request_is_terminal) {
  for (auto message : {"<Error><Code>InvalidRequest</Code></Error>",
                       "<Error><Code>RequestTimeout</Code>",
                       "<NotError><Code>RequestTimeout</Code></NotError>"}) {
    Server server{[&](const std::string&, const std::string&) {
      return Respond("400 Bad Request", message);
    }};
    auto store = LocalStore(server, 2);
    ListPage page;
    EXPECT_THROW(store->List("", false, "", 0, page), duckdb::HTTPException);
    EXPECT_EQ(server.Requests(), 1);
  }
}

TEST(S3ResponseTest, list_rejects_malformed_metadata) {
  for (auto fields :
       {"<Size>3</Size>", "<Key></Key>", "<Key>a</Key><Size>-1</Size>",
        "<Key>a</Key><Size>oops</Size>",
        "<Key>a</Key><LastModified>invalid</LastModified>"}) {
    Server server{[&](const std::string&, const std::string&) {
      return Respond("200 OK",
                     absl::StrCat("<ListBucketResult><Contents>", fields,
                                  "</Contents></ListBucketResult>"));
    }};
    auto store = LocalStore(server);
    ListPage page;
    EXPECT_THROW(store->List("", false, "", 0, page), duckdb::IOException);
    EXPECT_TRUE(page.objects.empty());
  }
}

TEST(S3ResponseTest, bulk_delete_escapes_keys_and_reports_all_errors) {
  Server server{[](const std::string& head, const std::string& body) {
    EXPECT_TRUE(head.starts_with("POST /base/bucket/?delete= "));
    EXPECT_TRUE(head.contains("Content-Type: application/xml"));
    EXPECT_TRUE(
      head.contains(absl::StrCat("Content-MD5: ", s3::Md5Base64(body))));
    EXPECT_TRUE(body.contains("<Key>a&amp;b</Key>"));
    EXPECT_TRUE(body.contains("<Key>&lt;key&gt;</Key>"));
    return Respond("200 OK",
                   "<DeleteResult><Error><Key>a&amp;b</Key><Code>Denied</"
                   "Code><Message>first</Message></Error>"
                   "<Error><Key>&lt;key&gt;</Key><Code>Busy</"
                   "Code><Message>second</Message></Error></DeleteResult>");
  }};
  auto store = LocalStore(server);
  const std::array keys{std::string{"a&b"}, std::string{"<key>"}};
  try {
    store->DeleteMany(keys);
    FAIL();
  } catch (const duckdb::IOException& error) {
    const std::string_view message = error.what();
    EXPECT_TRUE(message.contains("a&b")) << message;
    EXPECT_TRUE(message.contains("Denied: first")) << message;
    EXPECT_TRUE(message.contains("<key>")) << message;
    EXPECT_TRUE(message.contains("Busy: second")) << message;
  }
  EXPECT_EQ(server.Requests(), 1);
}

TEST(S3ResponseTest, delete_batches_use_provider_limits) {
  for (auto kind : {s3::Kind::R2, s3::Kind::S3}) {
    const size_t limit = kind == s3::Kind::R2 ? 700 : 1000;
    std::atomic<int> calls = 0;
    Server server{[&](const std::string& head, const std::string& body) {
      const auto i = calls++;
      if (i < 2) {
        EXPECT_TRUE(head.starts_with("POST /base/bucket/?delete= "));
        EXPECT_EQ(std::ranges::count(body, '&'), i == 0 ? limit : 1);
        return Respond("200 OK", "<DeleteResult/>");
      }
      EXPECT_TRUE(head.starts_with("DELETE /base/bucket/one "));
      return Respond("204 No Content", "");
    }};
    auto store = LocalStore(server, 0, kind);
    store->DeleteMany(std::vector<std::string>(limit + 1, "key&"));
    store->Delete("one");
    EXPECT_EQ(server.Requests(), 3);
  }
}

TEST(S3ResponseTest, xml_text_and_namespace_handling) {
  for (auto text :
       {"<Key>&lt;&#65;&#x20;&quot;&apos;&amp;é</Key>",
        "<s:Key xmlns:s='urn:s'><![CDATA[<A ]]><!-- "
        "-->&quot;&apos;&amp;é</s:Key>",
        "\xef\xbb\xbf<Key xmlns='urn:s'><![CDATA[<A \"'&é]]></Key>"}) {
    std::string value;
    ASSERT_TRUE(cloud::ReadXml(
      text, [](int, auto) {},
      [&](int, auto name, auto content) {
        EXPECT_EQ(name, "Key");
        value = content;
      }));
    EXPECT_EQ(value, "<A \"'&é");
  }
  for (auto text : {"", "<root>", "<a></b>", "<a/><b/>", "<x>&undefined;</x>",
                    "<x>\xff</x>", "<x>\x01</x>", "<!DOCTYPE x><x/>"}) {
    EXPECT_FALSE(
      cloud::ReadXml(text, [](int, auto) {}, [](int, auto, auto) {}));
  }
  std::string deep;
  for (int i = 0; i < 512; ++i) {
    deep += "<x>";
  }
  for (int i = 0; i < 512; ++i) {
    deep += "</x>";
  }
  EXPECT_FALSE(cloud::ReadXml(deep, [](int, auto) {}, [](int, auto, auto) {}));
}

}  // namespace
}  // namespace irs::httpfs::tests
