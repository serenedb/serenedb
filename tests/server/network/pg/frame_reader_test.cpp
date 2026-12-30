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

#include <absl/base/internal/endian.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "server/network/pg/frame_reader.hpp"
#include "server/network/pg/protocol.hpp"

namespace irs::pg {
namespace {

using duckdb::message::Buffer;
using duckdb::message::Chain;

constexpr uint32_t kMax = 1u << 20;

std::string TypedFrame(char type, std::string_view payload) {
  std::string frame;
  frame.push_back(type);
  char length[4];
  absl::big_endian::Store32(length, static_cast<uint32_t>(4 + payload.size()));
  frame.append(length, 4);
  frame.append(payload);
  return frame;
}

void Feed(Buffer& buf, std::string_view data) {
  size_t off = 0;
  while (off < data.size()) {
    const auto span = buf.Reserve(1);
    const size_t n = std::min(span.size(), data.size() - off);
    std::memcpy(span.data(), data.data() + off, n);
    buf.CommitWrite(n);
    off += n;
  }
}

TEST(PgFrameReader, ContiguousBorrowed) {
  Buffer buf{64, kMax};
  FrameReader reader{buf};
  const std::string frame =
    TypedFrame(PQ_MSG_QUERY, std::string_view{"hi\0", 3});
  Feed(buf, frame);

  const auto f = reader.TryAssemble(FrameKind::Typed, kMax);
  EXPECT_EQ(f.status, FrameStatus::Ok);
  EXPECT_EQ(f.type, PQ_MSG_QUERY);
  EXPECT_EQ(f.payload, std::string_view("hi\0", 3));
  EXPECT_EQ(f.recv_consume, frame.size());
  EXPECT_EQ(static_cast<const void*>(f.payload.data()),
            static_cast<const void*>(buf.Front().data() + 5));
  reader.Consume(f);
  EXPECT_FALSE(buf.Readable());
}

TEST(PgFrameReader, IncrementalNeedMore) {
  Buffer buf{64, kMax};
  FrameReader reader{buf};
  const std::string frame = TypedFrame(PQ_MSG_QUERY, "hello");
  Feed(buf, std::string_view{frame}.substr(0, 4));
  EXPECT_EQ(reader.TryAssemble(FrameKind::Typed, kMax).status,
            FrameStatus::NeedMore);
  Feed(buf, std::string_view{frame}.substr(4));
  const auto f = reader.TryAssemble(FrameKind::Typed, kMax);
  EXPECT_EQ(f.status, FrameStatus::Ok);
  EXPECT_EQ(f.payload, "hello");
}

TEST(PgFrameReader, SpanningLinearized) {
  Buffer buf{16, kMax};
  FrameReader reader{buf};
  const std::string payload(1024, 'x');
  const std::string frame = TypedFrame(PQ_MSG_QUERY, payload);
  Feed(buf, std::string_view{frame}.substr(0, 8));
  EXPECT_EQ(reader.TryAssemble(FrameKind::Typed, kMax).status,
            FrameStatus::NeedMore);
  Feed(buf, std::string_view{frame}.substr(8));

  const auto f = reader.TryAssemble(FrameKind::Typed, kMax);
  EXPECT_EQ(f.status, FrameStatus::Ok);
  EXPECT_EQ(f.type, PQ_MSG_QUERY);
  EXPECT_EQ(f.payload, payload);
  EXPECT_EQ(f.recv_consume, 0u);
  reader.Consume(f);
  EXPECT_FALSE(buf.Readable());
}

TEST(PgFrameReader, SpanningAfterBorrowedThatArrivedInParts) {
  Buffer buf{16, 16};
  FrameReader reader{buf};
  const std::string first = TypedFrame(PQ_MSG_QUERY, "abcdef");
  Feed(buf, std::string_view{first}.substr(0, 7));
  EXPECT_EQ(reader.TryAssemble(FrameKind::Typed, kMax).status,
            FrameStatus::NeedMore);
  Feed(buf, std::string_view{first}.substr(7));
  const auto borrowed = reader.TryAssemble(FrameKind::Typed, kMax);
  ASSERT_EQ(borrowed.status, FrameStatus::Ok);
  EXPECT_EQ(borrowed.payload, "abcdef");
  reader.Consume(borrowed);

  const std::string payload(40, 'y');
  Feed(buf, TypedFrame(PQ_MSG_QUERY, payload));
  const auto spanning = reader.TryAssemble(FrameKind::Typed, kMax);
  ASSERT_EQ(spanning.status, FrameStatus::Ok);
  EXPECT_EQ(spanning.payload, payload);
  EXPECT_FALSE(buf.Readable());
}

TEST(PgFrameReader, Pipelined) {
  Buffer buf{64, kMax};
  FrameReader reader{buf};
  Feed(buf, TypedFrame(PQ_MSG_SYNC, "") + TypedFrame(PQ_MSG_QUERY, "x"));

  const auto first = reader.TryAssemble(FrameKind::Typed, kMax);
  EXPECT_EQ(first.status, FrameStatus::Ok);
  EXPECT_EQ(first.type, PQ_MSG_SYNC);
  EXPECT_TRUE(first.payload.empty());
  reader.Consume(first);

  const auto second = reader.TryAssemble(FrameKind::Typed, kMax);
  EXPECT_EQ(second.status, FrameStatus::Ok);
  EXPECT_EQ(second.type, PQ_MSG_QUERY);
  EXPECT_EQ(second.payload, "x");
  reader.Consume(second);
  EXPECT_FALSE(buf.Readable());
}

TEST(PgFrameReader, TooLargeWhileSpanning) {
  Buffer buf{2, 2};
  FrameReader reader{buf};
  Feed(buf, TypedFrame(PQ_MSG_QUERY, std::string(100, 'a')));
  ASSERT_LT(buf.Front().size(), kFrameHeader);
  EXPECT_EQ(reader.TryAssemble(FrameKind::Typed, 8).status,
            FrameStatus::TooLarge);
}

TEST(PgFrameReader, MalformedWhileSpanning) {
  Buffer buf{2, 2};
  FrameReader reader{buf};
  std::string frame = TypedFrame(PQ_MSG_QUERY, "");
  absl::big_endian::Store32(frame.data() + 1, 3);
  Feed(buf, frame);
  ASSERT_LT(buf.Front().size(), kFrameHeader);
  EXPECT_EQ(reader.TryAssemble(FrameKind::Typed, kMax).status,
            FrameStatus::Malformed);
}

TEST(PgFrameReader, StartupFrame) {
  Buffer buf{64, kMax};
  FrameReader reader{buf};
  const std::string_view rest{"user\0postgres\0\0", 15};
  std::string frame;
  char length[4];
  absl::big_endian::Store32(length, static_cast<uint32_t>(4 + 4 + rest.size()));
  frame.append(length, 4);
  char code[4];
  absl::big_endian::Store32(code, static_cast<uint32_t>(PG_PROTOCOL_LATEST));
  frame.append(code, 4);
  frame.append(rest);
  Feed(buf, frame);

  const auto head = reader.Peek(FrameKind::Startup);
  ASSERT_TRUE(head);
  EXPECT_EQ(head->type, '\0');
  EXPECT_EQ(head->length, frame.size());

  const auto f =
    reader.TryAssemble(FrameKind::Startup, MAX_STARTUP_PACKET_LENGTH);
  EXPECT_EQ(f.status, FrameStatus::Ok);
  EXPECT_EQ(f.type, '\0');
  EXPECT_EQ(StartupCode(f.payload), static_cast<uint32_t>(PG_PROTOCOL_LATEST));
}

TEST(PgFrameReader, ReusesConsumedChunks) {
  duckdb::message::ChunkPool pool{0};
  Buffer buf{32, 32};
  buf.UsePool(&pool);
  pool.Resize(1);
  Feed(buf, std::string(32, 'a'));
  const auto* first = buf.ReadableEnd().chunk;
  Feed(buf, std::string(32, 'b'));
  buf.Consume(31);
  EXPECT_EQ(pool.Take(32), nullptr);
  buf.Consume(1);
  auto* recycled = pool.Take(32);
  ASSERT_NE(recycled, nullptr);
  EXPECT_EQ(recycled, first);
  EXPECT_EQ(recycled->Next(), nullptr);
  pool.Give({recycled, recycled, 0});
  Feed(buf, "c");
  EXPECT_EQ(buf.ReadableEnd().chunk, first);
  EXPECT_EQ(buf.Front(), std::string(32, 'b'));
  buf.Consume(32);
  EXPECT_EQ(buf.Front(), "c");
  pool.Resize(0);
  EXPECT_EQ(pool.Take(32), nullptr);
  Feed(buf, std::string(32, 'd'));
  buf.Consume(32);
  EXPECT_EQ(buf.Front(), "d");
  EXPECT_EQ(pool.Take(32), nullptr);
}

TEST(PgFrameReader, PeekLeavesTheFrameUnread) {
  Buffer buf{64, kMax};
  FrameReader reader{buf};
  EXPECT_FALSE(reader.Peek(FrameKind::Typed));
  const std::string frame = TypedFrame(PQ_MSG_COPY_DATA, "row");
  Feed(buf, std::string_view{frame}.substr(0, 4));
  EXPECT_FALSE(reader.Peek(FrameKind::Typed));
  Feed(buf, std::string_view{frame}.substr(4));

  const auto head = reader.Peek(FrameKind::Typed);
  ASSERT_TRUE(head);
  EXPECT_EQ(head->type, PQ_MSG_COPY_DATA);
  EXPECT_EQ(head->length, 4u + 3u);
  EXPECT_FALSE(buf.ReadableView(frame.size()).Empty());
  EXPECT_TRUE(buf.ReadableView(frame.size() + 1).Empty());
}

TEST(PgFrameReader, PeekAcrossChunks) {
  Buffer buf{2, 2};
  FrameReader reader{buf};
  Feed(buf, TypedFrame(PQ_MSG_COPY_DATA, std::string(300, 'r')));
  ASSERT_LT(buf.Front().size(), kFrameHeader);

  const auto head = reader.Peek(FrameKind::Typed);
  ASSERT_TRUE(head);
  EXPECT_EQ(head->type, PQ_MSG_COPY_DATA);
  EXPECT_EQ(head->length, 4u + 300u);
}

TEST(PgFrameReader, RetainedChunksOutliveConsume) {
  duckdb::message::ChunkPool pool{1};
  Buffer buf{32, 32};
  buf.UsePool(&pool);
  FrameReader reader{buf};
  Chain retained;
  buf.RetainConsumed(&retained);
  const std::string first(27, 'a');
  const std::string second(27, 'b');
  Feed(buf, TypedFrame(PQ_MSG_QUERY, first) + TypedFrame(PQ_MSG_QUERY, second));

  const auto f1 = reader.TryAssemble(FrameKind::Typed, kMax);
  ASSERT_EQ(f1.status, FrameStatus::Ok);
  EXPECT_NE(f1.recv_consume, 0u);
  reader.Consume(f1);
  const auto f2 = reader.TryAssemble(FrameKind::Typed, kMax);
  ASSERT_EQ(f2.status, FrameStatus::Ok);
  EXPECT_NE(f2.recv_consume, 0u);
  reader.Consume(f2);
  EXPECT_FALSE(buf.Readable());

  EXPECT_NE(retained.head, nullptr);
  EXPECT_EQ(pool.Take(32), nullptr);
  EXPECT_EQ(f1.payload, first);
  EXPECT_EQ(f2.payload, second);
  buf.RetainConsumed(nullptr);
}

}  // namespace
}  // namespace irs::pg
