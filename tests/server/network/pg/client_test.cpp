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
#include <absl/strings/str_cat.h>
#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "server/network/pg/client.hpp"
#include "server/network/pg/conninfo.hpp"
#include "server/network/pg/protocol.hpp"

namespace irs::pg {
namespace {

constexpr int kWaitMs = 10000;
constexpr size_t kBig = (1 << 20) + (1 << 19) + 17;

std::string Message(char type, std::string_view payload) {
  std::string message(5, type);
  absl::big_endian::Store32(message.data() + 1,
                            static_cast<uint32_t>(4 + payload.size()));
  message.append(payload);
  return message;
}

std::string Cstr(std::string_view text) {
  return absl::StrCat(text, std::string_view{"\0", 1});
}

std::string Ready() { return Message(PQ_MSG_READY_FOR_QUERY, "I"); }

std::string Welcome() {
  return Message(PQ_MSG_AUTHENTICATION_REQUEST, std::string(4, '\0')) +
         Message(PQ_MSG_PARAMETER_STATUS,
                 Cstr("server_version") + Cstr("17.0")) +
         Message(PQ_MSG_BACKEND_KEY_DATA, std::string(8, '\1')) + Ready();
}

std::string CopyOut() {
  return Message(PQ_MSG_COPY_OUT_RESPONSE, std::string(3, '\0'));
}

std::string CopyData(std::string_view row) {
  return Message(PQ_MSG_COPY_DATA, row);
}

std::string CopyEnd(std::string_view tag) {
  return Message(PQ_MSG_COPY_DONE, "") +
         Message(PQ_MSG_COMMAND_COMPLETE, Cstr(tag)) + Ready();
}

std::string QueryFailed(std::string_view code, std::string_view text) {
  return Message(
           PQ_MSG_ERROR_RESPONSE,
           absl::StrCat("SERROR", std::string_view{"\0", 1}, "C", Cstr(code),
                        "M", Cstr(text), std::string_view{"\0", 1})) +
         Ready();
}

std::string SelectOne() {
  std::string field = Cstr("?column?");
  field.append(18, '\0');
  absl::big_endian::Store32(field.data() + 15, 23);
  absl::big_endian::Store16(field.data() + 19, 4);
  absl::big_endian::Store32(field.data() + 21, 0xFFFFFFFF);
  std::string row(6, '\0');
  absl::big_endian::Store16(row.data(), 1);
  absl::big_endian::Store32(row.data() + 2, 1);
  row += '1';
  return Message(PQ_MSG_ROW_DESCRIPTION, std::string{"\0\1", 2} + field) +
         Message(PQ_MSG_DATA_ROW, row) +
         Message(PQ_MSG_COMMAND_COMPLETE, Cstr("SELECT 1")) + Ready();
}

struct Step {
  std::string reply;
  bool read = true;
  bool gated = false;
  size_t rows = 0;
  std::function<std::string(size_t)> row;
};

class FakeServer {
 public:
  explicit FakeServer(std::vector<Step> steps) : _steps{std::move(steps)} {
    _listener = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ::bind(_listener, reinterpret_cast<sockaddr*>(&address), sizeof(address));
    socklen_t size = sizeof(address);
    ::getsockname(_listener, reinterpret_cast<sockaddr*>(&address), &size);
    _port = ntohs(address.sin_port);
    ::listen(_listener, 1);
    _thread = std::thread{[this] { Serve(); }};
  }

  ~FakeServer() {
    Open();
    _thread.join();
    ::close(_listener);
  }

  void Open() {
    if (!_opened) {
      _opened = true;
      _gate.set_value();
    }
  }

  ConnInfo Info() const {
    return ParseConnInfo(absl::StrCat("host=127.0.0.1 port=", _port,
                                      " user=test dbname=test sslmode=disable"),
                         false);
  }

 private:
  static bool Wait(int fd) {
    pollfd ready{.fd = fd, .events = POLLIN, .revents = 0};
    return ::poll(&ready, 1, kWaitMs) == 1;
  }

  static bool Read(int fd, char* into, size_t size) {
    while (size != 0) {
      if (!Wait(fd)) {
        return false;
      }
      const auto read = ::recv(fd, into, size, 0);
      if (read <= 0) {
        return false;
      }
      into += read;
      size -= static_cast<size_t>(read);
    }
    return true;
  }

  static bool ReadMessage(int fd, bool startup) {
    char header[5];
    const size_t tag = startup ? 0 : 1;
    if (!Read(fd, header, tag + 4)) {
      return false;
    }
    std::string body(absl::big_endian::Load32(header + tag) - 4, '\0');
    return Read(fd, body.data(), body.size());
  }

  static bool Send(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
      const auto sent = ::send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
      if (sent <= 0) {
        return false;
      }
      bytes.remove_prefix(static_cast<size_t>(sent));
    }
    return true;
  }

  void Serve() {
    if (!Wait(_listener)) {
      return;
    }
    const int peer = ::accept(_listener, nullptr, nullptr);
    bool startup = true;
    const auto gate = _gate.get_future();
    for (const auto& step : _steps) {
      if (step.read && !ReadMessage(peer, std::exchange(startup, false))) {
        break;
      }
      if (step.gated) {
        gate.wait();
      }
      bool sent = Send(peer, step.reply);
      for (size_t i = 0; sent && i != step.rows; ++i) {
        sent = Send(peer, step.row(i));
      }
      if (!sent) {
        break;
      }
    }
    char byte = 0;
    while (Wait(peer) && ::recv(peer, &byte, 1, 0) > 0) {
    }
    ::close(peer);
  }

  std::vector<Step> _steps;
  std::promise<void> _gate;
  bool _opened = false;
  int _listener = -1;
  uint16_t _port = 0;
  std::thread _thread;
};

std::string Pattern(size_t size) {
  std::string bytes(size, '\0');
  for (size_t i = 0; i < size; ++i) {
    bytes[i] = static_cast<char>('a' + i % 23);
  }
  return bytes;
}

std::string TextColumn(std::string_view name) {
  std::string field = Cstr(name);
  const auto at = field.size();
  field.append(18, '\0');
  absl::big_endian::Store32(field.data() + at + 6, 25);
  absl::big_endian::Store16(field.data() + at + 10, 0xFFFF);
  absl::big_endian::Store32(field.data() + at + 12, 0xFFFFFFFF);
  return Message(PQ_MSG_ROW_DESCRIPTION, std::string{"\0\1", 2} + field);
}

TEST(PgClient, CopyPiecesCarryEveryPayloadByte) {
  const auto big = Pattern(kBig);
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = CopyOut() + CopyData("one\n") + CopyData("") +
              Message(PQ_MSG_NOTICE_RESPONSE, Cstr(Cstr("SNOTICE"))) +
              CopyData(big) +
              Message(PQ_MSG_PARAMETER_STATUS,
                      Cstr("application_name") + Cstr("sync")) +
              CopyData("two\n") + CopyEnd("COPY 3")},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyOut("COPY t TO STDOUT")) << conn.ErrorText();
  std::string received;
  size_t pieces = 0;
  for (;;) {
    std::string_view piece;
    const auto status = conn.NextCopyPiece(piece, kForever);
    if (status != CopyStatus::Data) {
      ASSERT_EQ(status, CopyStatus::Done) << conn.ErrorText();
      break;
    }
    received.append(piece);
    ++pieces;
  }
  EXPECT_EQ(received, absl::StrCat("one\n", big, "two\n"));
  EXPECT_GE(pieces, 4u);
  EXPECT_EQ(conn.Parameter("application_name"), "sync");
  EXPECT_EQ(conn.TransactionStatus(), 'I');
}

TEST(PgClient, CopyDataJoinsAMessageAcrossChunks) {
  const auto big = Pattern(kBig);
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = CopyOut() + CopyData(big) + CopyData("tail") + CopyEnd("COPY 2")},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyOut("COPY t TO STDOUT")) << conn.ErrorText();
  std::string_view data;
  ASSERT_EQ(conn.NextCopyData(data, kForever), CopyStatus::Data);
  EXPECT_EQ(data, big);
  ASSERT_EQ(conn.NextCopyData(data, kForever), CopyStatus::Data);
  EXPECT_EQ(data, "tail");
  EXPECT_EQ(conn.NextCopyData(data, kForever), CopyStatus::Done);
}

TEST(PgClient, CopyPieceWaitsOnlyWhenAsked) {
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = CopyOut() + CopyData("first")},
    {.reply = CopyData("second") + CopyEnd("COPY 2"),
     .read = false,
     .gated = true},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyOut("COPY t TO STDOUT")) << conn.ErrorText();
  std::string_view piece;
  ASSERT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Data);
  EXPECT_EQ(piece, "first");
  EXPECT_EQ(conn.NextCopyPiece(piece, kNoWait), CopyStatus::Pending);
  server.Open();
  ASSERT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Data);
  EXPECT_EQ(piece, "second");
  EXPECT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Done);
}

TEST(PgClient, AbandonedCopyIsDrainedBeforeTheNextQuery) {
  const auto big = Pattern(kBig);
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = CopyOut() + CopyData(big) + CopyData("rest") + CopyEnd("COPY 2")},
    {.reply = SelectOne()},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyOut("COPY t TO STDOUT")) << conn.ErrorText();
  std::string_view piece;
  ASSERT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Data);
  ASSERT_LT(piece.size(), big.size());
  Result result;
  ASSERT_TRUE(conn.Execute("SELECT 1", &result)) << conn.ErrorText();
  ASSERT_EQ(result.Rows(), 1u);
  EXPECT_EQ(result.Value(0, 0), "1");
}

TEST(PgClient, ServerErrorEndsTheCopy) {
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = CopyOut() + CopyData("row\n") +
              QueryFailed("57014", "canceling statement due to user request")},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyOut("COPY t TO STDOUT")) << conn.ErrorText();
  std::string_view piece;
  ASSERT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Data);
  EXPECT_EQ(piece, "row\n");
  EXPECT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Failed);
  EXPECT_EQ(conn.Error().errcode, ERRCODE_QUERY_CANCELED);
  EXPECT_EQ(conn.Error().errmsg, "canceling statement due to user request");
  EXPECT_TRUE(conn.IsOpen());
}

TEST(PgClient, InvalidCopyDataLengthBreaksTheConnection) {
  std::string bad = CopyData("");
  absl::big_endian::Store32(bad.data() + 1, 2);
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = CopyOut() + bad},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyOut("COPY t TO STDOUT")) << conn.ErrorText();
  std::string_view piece;
  EXPECT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Failed);
  EXPECT_EQ(conn.Error().errcode, ERRCODE_PROTOCOL_VIOLATION);
  EXPECT_EQ(conn.Error().errmsg,
            "lost synchronization with server: got message type with invalid "
            "length");
}

TEST(PgClient, ShortDescriptionBreaksTheConnection) {
  for (const auto& [reply, problem] : {
         std::pair{Message(PQ_MSG_ROW_DESCRIPTION,
                           std::string{"\0\1", 2} + Cstr("?column?")),
                   "insufficient data in \"T\" message"},
         std::pair{Message(PQ_MSG_PARAMETER_DESCRIPTION,
                           std::string{"\0\2\0\0\0\x17", 6}),
                   "insufficient data in \"t\" message"},
         std::pair{TextColumn("value") +
                     Message(PQ_MSG_DATA_ROW, std::string{"\0\1\0\0", 4}),
                   "unexpected field count in \"D\" message"},
       }) {
    FakeServer server{{
      {.reply = Welcome()},
      {.reply = reply + Ready()},
    }};
    Connection conn;
    ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
    Result result;
    EXPECT_FALSE(conn.Execute("SELECT 1", &result));
    EXPECT_EQ(conn.Error().errcode, ERRCODE_PROTOCOL_VIOLATION);
    EXPECT_EQ(conn.Error().errmsg, problem);
    EXPECT_FALSE(conn.IsOpen());
  }
}

TEST(PgClient, ResultPastFourGibibytesKeepsEveryValue) {
  if (!std::getenv("SDB_LONG_TESTS")) {
    GTEST_SKIP() << "too long for a PR run: test.py --long-tests runs it";
  }
  constexpr size_t kValue = (size_t{64} << 20) + 7;
  constexpr size_t kRows = (size_t{4} << 30) / kValue + 2;
  const auto pattern = Pattern(kValue);
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = TextColumn("value"),
     .rows = kRows,
     .row =
       [&](size_t i) {
         std::string row(6, '\0');
         absl::big_endian::Store16(row.data(), 1);
         absl::big_endian::Store32(row.data() + 2,
                                   static_cast<uint32_t>(kValue));
         row += pattern;
         absl::big_endian::Store64(row.data() + 6, i);
         return Message(PQ_MSG_DATA_ROW, row);
       }},
    {.reply =
       Message(PQ_MSG_COMMAND_COMPLETE, Cstr(absl::StrCat("SELECT ", kRows))) +
       Ready(),
     .read = false},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  Result result;
  ASSERT_TRUE(conn.Execute("SELECT value FROM big", &result))
    << conn.ErrorText();
  ASSERT_EQ(result.Rows(), kRows);
  const auto tail = std::string_view{pattern}.substr(sizeof(uint64_t));
  for (size_t i = 0; i != kRows; ++i) {
    const auto value = result.Value(i, 0);
    ASSERT_EQ(value.size(), kValue) << i;
    EXPECT_EQ(absl::big_endian::Load64(value.data()), i) << i;
    EXPECT_TRUE(value.substr(sizeof(uint64_t)) == tail) << i;
  }
}

TEST(PgClient, CopyDoneEndsCopyBoth) {
  FakeServer server{{
    {.reply = Welcome()},
    {.reply = Message(PQ_MSG_COPY_BOTH_RESPONSE, std::string(3, '\0')) +
              CopyData("w") + Message(PQ_MSG_COPY_DONE, "")},
  }};
  Connection conn;
  ASSERT_TRUE(conn.Connect(server.Info(), {})) << conn.ErrorText();
  ASSERT_TRUE(conn.StartCopyBoth("START_REPLICATION")) << conn.ErrorText();
  std::string_view piece;
  ASSERT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Data);
  EXPECT_EQ(piece, "w");
  EXPECT_EQ(conn.NextCopyPiece(piece, kForever), CopyStatus::Done);
}

}  // namespace
}  // namespace irs::pg
