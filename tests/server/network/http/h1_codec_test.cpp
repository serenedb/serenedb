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
#include <cstddef>
#include <functional>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "server/network/http/h1_codec.hpp"

using namespace sdb::network;

namespace {

std::string Flatten(sdb::message::SequenceView view) {
  std::string out;
  for (const auto piece : view) {
    out.append(sdb::message::AsChars(piece));
  }
  return out;
}

void Write(sdb::message::Buffer& buffer, std::string_view data) {
  while (!data.empty()) {
    const auto span = buffer.Reserve(1);
    const size_t take = std::min(span.size(), data.size());
    std::copy_n(data.data(), take, span.data());
    buffer.CommitWrite(take);
    data.remove_prefix(take);
  }
}

bool Aliases(sdb::message::Buffer& buffer, std::string_view view) {
  for (const auto piece : buffer.ReadableView()) {
    const auto bytes = sdb::message::AsChars(piece);
    if (std::less_equal<>{}(bytes.data(), view.data()) &&
        std::less<>{}(view.data(), bytes.data() + bytes.size())) {
      return true;
    }
  }
  return false;
}

struct HeadResult {
  bool ok = false;
  bool cont = false;
  int error = 0;
  uint64_t content_length = 0;
  bool chunked = false;
  bool keep_alive = false;
  size_t head_size = 0;
  HttpRequest request;
};

struct Connection {
  explicit Connection(size_t chunk = 4096, H1Limits limits = {})
    : codec{limits}, recv{chunk, chunk} {}

  HeadResult ReadHead(std::string_view input, size_t step = 4096) {
    HeadResult result;
    for (;;) {
      auto unparsed = recv.ReadableView();
      unparsed.RemovePrefix(codec.HeadSize());
      if (!unparsed.Empty()) {
        const auto fed =
          codec.ParseHead(sdb::message::AsChars(*unparsed.begin()));
        if (fed.event == H1Event::Head) {
          result.request = codec.TakeHead(recv.ReadableView(codec.HeadSize()));
        }
        if (codec.Failed()) {
          result.error = std::to_underlying(codec.ErrorStatus());
          return result;
        }
        if (fed.event == H1Event::Head) {
          result.ok = true;
          result.cont = codec.ExpectsContinue();
          result.content_length = codec.ContentLength();
          result.chunked = codec.IsChunked();
          result.keep_alive = codec.KeepAlive();
          result.head_size = codec.HeadSize();
          return result;
        }
        if (fed.consumed != 0) {
          continue;
        }
      }
      if (input.empty()) {
        return result;
      }
      const auto write = input.substr(0, step);
      Write(recv, write);
      input.remove_prefix(write.size());
    }
  }

  H1Codec codec;
  sdb::message::Buffer recv;
};

}  // namespace

TEST(NetworkH1Codec, HeadFragmentationInvariant) {
  const std::string_view request =
    "GET /path/longer-than-any-inline-string?q=1 HTTP/1.1\r\n"
    "Host: example\r\n"
    "X-Trace: abc\r\n"
    "X-Request-Identifier: 0123456789abcdef0123456789abcdef\r\n"
    "\r\n";
  for (const size_t chunk : {size_t{16}, size_t{4096}}) {
    for (const size_t step : {size_t{1}, size_t{3}, size_t{7}, size_t{4096}}) {
      Connection connection{chunk};
      const HeadResult result = connection.ReadHead(request, step);
      ASSERT_TRUE(result.ok) << "chunk=" << chunk << " step=" << step;
      EXPECT_EQ(result.request.method, irs::http::Method::Get);
      EXPECT_EQ(result.request.target,
                "/path/longer-than-any-inline-string?q=1");
      EXPECT_EQ(result.request.Header(HttpHeader::Host), "example");
      EXPECT_EQ(result.request.Header("x-trace"), "abc");
      EXPECT_EQ(result.request.Header("x-request-identifier"),
                "0123456789abcdef0123456789abcdef");
      EXPECT_EQ(result.content_length, 0u);
      EXPECT_FALSE(result.chunked);
      EXPECT_TRUE(result.keep_alive);
      EXPECT_EQ(result.head_size, request.size());
      EXPECT_EQ(Aliases(connection.recv, result.request.target), chunk == 4096);
    }
  }
}

TEST(NetworkH1Codec, PipelinedRequests) {
  Connection connection;
  Write(connection.recv,
        "GET /first HTTP/1.1\r\nHost: h\r\n\r\n"
        "POST /second HTTP/1.1\r\nHost: h\r\nContent-Length: 4\r\n\r\nbody"
        "GET /third HTTP/1.1\r\nHost: h\r\n\r\n");
  for (const std::string_view target : {"/first", "/second", "/third"}) {
    const HeadResult result = connection.ReadHead({});
    ASSERT_TRUE(result.ok) << target;
    EXPECT_EQ(result.request.target, target);
    connection.recv.Consume(result.head_size + result.content_length);
    connection.codec.Reset();
  }
}

TEST(NetworkH1Codec, HeadAfterConsumedChunk) {
  Connection connection{16};
  Write(connection.recv, "0123456789abcdef");
  connection.recv.Consume(16);
  const HeadResult result =
    connection.ReadHead("GET /after HTTP/1.1\r\nHost: h\r\n\r\n");
  ASSERT_TRUE(result.ok);
  EXPECT_EQ(result.request.target, "/after");
}

TEST(NetworkH1Codec, ChunkedHeadOutlivesReceiveBuffer) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /owned/target HTTP/1.1\r\nHost: example\r\n"
    "X-Long: 0123456789abcdef0123456789abcdef\r\n"
    "Transfer-Encoding: chunked\r\n\r\n",
    7);
  ASSERT_TRUE(result.ok);
  EXPECT_TRUE(result.chunked);
  EXPECT_FALSE(Aliases(connection.recv, result.request.target));
  EXPECT_FALSE(
    Aliases(connection.recv, result.request.Header(HttpHeader::Host)));
  connection.recv.Consume(result.head_size);
  EXPECT_EQ(result.request.target, "/owned/target");
  EXPECT_EQ(result.request.Header(HttpHeader::Host), "example");
  EXPECT_EQ(result.request.Header("x-long"),
            "0123456789abcdef0123456789abcdef");
  EXPECT_EQ(result.request.Header(HttpHeader::TransferEncoding), "chunked");
}

TEST(NetworkH1Codec, ContentLengthFraming) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /ingest HTTP/1.1\r\nHost: h\r\nContent-Length: 11\r\n\r\n");
  ASSERT_TRUE(result.ok);
  EXPECT_EQ(result.request.method, irs::http::Method::Post);
  EXPECT_EQ(result.content_length, 11u);
  EXPECT_FALSE(result.chunked);
}

TEST(NetworkH1Codec, DecodeChunkedBody) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n");
  ASSERT_TRUE(result.ok);
  EXPECT_TRUE(result.chunked);
  EXPECT_EQ(result.request.method, irs::http::Method::Post);

  sdb::message::Buffer out{256, 4096};
  sdb::message::Writer writer{out};
  std::string_view body = "5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
  bool done = false;
  while (!done) {
    const auto step = connection.codec.DecodeBody(body, writer);
    body.remove_prefix(step.consumed);
    ASSERT_FALSE(step.error);
    if (step.done) {
      done = true;
    } else {
      ASSERT_NE(step.consumed, 0u);
    }
  }
  writer.Commit(false);
  EXPECT_EQ(Flatten(out.Written()), "hello world");
}

TEST(NetworkH1Codec, DecodeChunkedBodyWithTrailers) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n");
  ASSERT_TRUE(result.ok);
  connection.recv.Consume(result.head_size);

  sdb::message::Buffer out{256, 4096};
  sdb::message::Writer writer{out};
  const std::string body =
    "5\r\nhello\r\n0\r\nX-Checksum: abc\r\nX-Trailer-Two: "
    "0123456789abcdef0123456789abcdef\r\n\r\n";
  const auto step = connection.codec.DecodeBody(body, writer);
  ASSERT_FALSE(step.error);
  EXPECT_TRUE(step.done);
  EXPECT_EQ(step.consumed, body.size());
  writer.Commit(false);
  EXPECT_EQ(Flatten(out.Written()), "hello");
  EXPECT_EQ(result.request.Header("x-checksum"), "");
}

TEST(NetworkH1Codec, RejectsMalformedChunkedBody) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n");
  ASSERT_TRUE(result.ok);
  connection.recv.Consume(result.head_size);

  sdb::message::Buffer out{256, 4096};
  sdb::message::Writer writer{out};
  const auto step = connection.codec.DecodeBody("zz\r\nhello\r\n", writer);
  EXPECT_TRUE(step.error);
  EXPECT_FALSE(step.done);
  EXPECT_EQ(std::to_underlying(connection.codec.ErrorStatus()), 400);
  EXPECT_TRUE(connection.codec.DecodeBody("0\r\n\r\n", writer).error);
  writer.Commit(false);
}

TEST(NetworkH1Codec, RejectsTransferEncodingWithContentLength) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n"
    "Content-Length: 5\r\n\r\n");
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error, 400);
}

TEST(NetworkH1Codec, RejectsTransferEncodingThatDoesNotEndChunked) {
  for (const std::string_view coding : {"gzip", "chunked, gzip", "identity"}) {
    Connection connection;
    const HeadResult result = connection.ReadHead(
      absl::StrCat("POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: ", coding,
                   "\r\n\r\nGET / HTTP/1.1\r\nHost: h\r\n\r\n"));
    EXPECT_FALSE(result.ok) << coding;
    EXPECT_EQ(result.error, 400) << coding;
  }
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: gzip, chunked\r\n\r\n");
  EXPECT_TRUE(result.ok);
  EXPECT_TRUE(result.chunked);
}

TEST(NetworkH1Codec, HeaderValueEndsBeforeWhitespace) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST / HTTP/1.1\r\nHost: h \t \r\nContent-Length: 2\r\n"
    "Expect: 100-continue \r\nX-Empty: \t\r\nX-Inner: a \t b\t\r\n\r\n");
  ASSERT_TRUE(result.ok);
  EXPECT_TRUE(result.cont);
  EXPECT_EQ(result.request.Header("Host"), "h");
  EXPECT_EQ(result.request.Header("X-Empty"), "");
  EXPECT_EQ(result.request.Header("X-Inner"), "a \t b");
}

TEST(NetworkH1Codec, RejectsConflictingContentLength) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nContent-Length: "
    "5\r\nContent-Length: 6\r\n\r\n");
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error, 400);
}

TEST(NetworkH1Codec, RejectsOversizedHead) {
  std::string request = "GET / HTTP/1.1\r\nHost: example\r\nBig: ";
  request.append(2048, 'a');
  request.append("\r\n\r\n");
  Connection connection{4096, H1Limits{.max_head_bytes = 256}};
  const HeadResult result = connection.ReadHead(request);
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error, 431);
}

TEST(NetworkH1Codec, HeadLimitCountsTheWholeHead) {
  const std::string_view request = "GET / HTTP/1.1\r\nHost: example\r\n\r\n";
  for (const size_t step : {size_t{1}, size_t{4096}}) {
    Connection exact{4096, H1Limits{.max_head_bytes = request.size()}};
    EXPECT_TRUE(exact.ReadHead(request, step).ok) << "step=" << step;
    Connection over{4096, H1Limits{.max_head_bytes = request.size() - 1}};
    EXPECT_EQ(over.ReadHead(request, step).error, 431) << "step=" << step;
  }
}

TEST(NetworkH1Codec, ExpectContinueWithBody) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nContent-Length: 4\r\n"
    "Expect: 100-continue\r\n\r\n");
  ASSERT_TRUE(result.ok);
  EXPECT_TRUE(result.cont);
  EXPECT_EQ(result.content_length, 4u);
}

TEST(NetworkH1Codec, ExpectContinueWithoutBodyIsHead) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "GET / HTTP/1.1\r\nHost: h\r\nExpect: 100-continue\r\n\r\n");
  ASSERT_TRUE(result.ok);
  EXPECT_FALSE(result.cont);
}

TEST(NetworkH1Codec, RejectsUnknownExpectation) {
  Connection connection;
  const HeadResult result = connection.ReadHead(
    "POST /x HTTP/1.1\r\nHost: h\r\nContent-Length: 4\r\n"
    "Expect: something-else\r\n\r\n");
  EXPECT_FALSE(result.ok);
  EXPECT_EQ(result.error, 417);
}

TEST(MessageSequenceView, RemovePrefixAndContiguous) {
  const std::string_view data = "head-bytes|body-across-several-chunks";
  sdb::message::Buffer buffer{16, 16};
  Write(buffer, data);
  std::string scratch;
  for (size_t skip = 0; skip <= data.size(); ++skip) {
    auto view = buffer.ReadableView(data.size());
    view.RemovePrefix(skip);
    EXPECT_EQ(Flatten(view), data.substr(skip)) << "skip=" << skip;
    EXPECT_EQ(view.Contiguous(scratch), data.substr(skip)) << "skip=" << skip;
  }
  const auto first = buffer.ReadableView(10);
  EXPECT_EQ(first.Contiguous(scratch), "head-bytes");
  EXPECT_NE(first.Contiguous(scratch).data(), scratch.data());
}

TEST(MessageSequenceView, EmptyBufferHasNothingReadable) {
  sdb::message::Buffer buffer{16, 16};
  EXPECT_FALSE(buffer.Readable());
  EXPECT_TRUE(buffer.ReadableView(0).Empty());
  EXPECT_TRUE(buffer.ReadableView().Empty());
}

TEST(MessageSequenceView, ReadableViewSkipsConsumedChunk) {
  sdb::message::Buffer buffer{16, 16};
  Write(buffer, "0123456789abcdef");
  buffer.Consume(16);
  Write(buffer, "next");
  EXPECT_TRUE(buffer.ReadableView(5).Empty());
  EXPECT_EQ(sdb::message::AsChars(*buffer.ReadableView(4).begin()), "next");
  EXPECT_EQ(sdb::message::AsChars(*buffer.ReadableView().begin()), "next");
}

TEST(MessageSequenceView, ReadableViewResumesFromCursor) {
  sdb::message::Buffer buffer{16, 16};
  Write(buffer, "0123");
  buffer.Consume(2);
  const std::string_view rest = "456789abcdefghijklmnopqrstuvwxyz";
  sdb::message::ReadCursor cursor;
  std::string scratch;
  for (size_t i = 0; i < rest.size(); i += 3) {
    EXPECT_TRUE(buffer.ReadableView(35, cursor).Empty());
    Write(buffer, rest.substr(i, 3));
  }
  EXPECT_TRUE(buffer.ReadableView(35, cursor).Empty());
  Write(buffer, "!");
  EXPECT_EQ(buffer.ReadableView(35, cursor).Copy(scratch),
            "23456789abcdefghijklmnopqrstuvwxyz!");
}
