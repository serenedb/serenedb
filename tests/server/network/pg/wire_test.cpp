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

#include <cstdint>
#include <string>
#include <string_view>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "server/network/pg/protocol.hpp"
#include "server/network/pg/wire.hpp"

namespace irs::pg {
namespace {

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

std::string StartupFrame(uint32_t code, std::string_view rest) {
  std::string frame;
  char length[4];
  absl::big_endian::Store32(length, static_cast<uint32_t>(4 + 4 + rest.size()));
  frame.append(length, 4);
  char code_bytes[4];
  absl::big_endian::Store32(code_bytes, code);
  frame.append(code_bytes, 4);
  frame.append(rest);
  return frame;
}

std::string Bytes(duckdb::message::Buffer& buffer) {
  std::string bytes;
  for (const auto piece : buffer.Written()) {
    bytes.append(reinterpret_cast<const char*>(piece.data()), piece.size());
  }
  return bytes;
}

std::string Diagnostic(
  std::initializer_list<std::pair<char, std::string_view>> fields) {
  std::string body;
  for (const auto& [code, value] : fields) {
    body += code;
    body += value;
    body += '\0';
  }
  body += '\0';
  return body;
}

TEST(PgWire, TypedFrameFragmentation) {
  const std::string frame =
    TypedFrame(PQ_MSG_QUERY, std::string_view{"SELECT 1\0", 9});
  for (size_t n = 0; n < frame.size(); ++n) {
    const auto partial = ParseFrame(frame.substr(0, n), FrameKind::Typed, kMax);
    EXPECT_EQ(partial.status, FrameStatus::NeedMore) << "n=" << n;
  }
  const auto whole = ParseFrame(frame, FrameKind::Typed, kMax);
  ASSERT_EQ(whole.status, FrameStatus::Ok);
  EXPECT_EQ(whole.consumed, frame.size());
  EXPECT_EQ(whole.type, PQ_MSG_QUERY);
  EXPECT_EQ(whole.payload, std::string_view("SELECT 1\0", 9));
}

TEST(PgWire, TypedFramePipelined) {
  const std::string one = TypedFrame(PQ_MSG_SYNC, "");
  const std::string two =
    one + TypedFrame(PQ_MSG_QUERY, std::string_view{"x\0", 2});
  const auto first = ParseFrame(two, FrameKind::Typed, kMax);
  ASSERT_EQ(first.status, FrameStatus::Ok);
  EXPECT_EQ(first.type, PQ_MSG_SYNC);
  EXPECT_EQ(first.consumed, one.size());
  EXPECT_TRUE(first.payload.empty());

  const auto second = ParseFrame(std::string_view{two}.substr(first.consumed),
                                 FrameKind::Typed, kMax);
  ASSERT_EQ(second.status, FrameStatus::Ok);
  EXPECT_EQ(second.type, PQ_MSG_QUERY);
}

TEST(PgWire, StartupAndSslAndCancelCodes) {
  const std::string startup = StartupFrame(
    PG_PROTOCOL_LATEST, std::string_view{"user\0postgres\0\0", 15});
  const auto parsed =
    ParseFrame(startup, FrameKind::Startup, MAX_STARTUP_PACKET_LENGTH);
  ASSERT_EQ(parsed.status, FrameStatus::Ok);
  EXPECT_EQ(parsed.type, '\0');
  EXPECT_EQ(StartupCode(parsed.payload),
            static_cast<uint32_t>(PG_PROTOCOL_LATEST));

  const std::string ssl = StartupFrame(NEGOTIATE_SSL_CODE, "");
  const auto ssl_parsed =
    ParseFrame(ssl, FrameKind::Startup, MAX_STARTUP_PACKET_LENGTH);
  ASSERT_EQ(ssl_parsed.status, FrameStatus::Ok);
  EXPECT_EQ(ssl_parsed.consumed, 8u);
  EXPECT_EQ(StartupCode(ssl_parsed.payload),
            static_cast<uint32_t>(NEGOTIATE_SSL_CODE));

  const std::string cancel =
    StartupFrame(CANCEL_REQUEST_CODE,
                 std::string_view{"\x00\x00\x00\x01\x00\x00\x00\x02", 8});
  const auto cancel_parsed =
    ParseFrame(cancel, FrameKind::Startup, MAX_STARTUP_PACKET_LENGTH);
  ASSERT_EQ(cancel_parsed.status, FrameStatus::Ok);
  EXPECT_EQ(StartupCode(cancel_parsed.payload),
            static_cast<uint32_t>(CANCEL_REQUEST_CODE));
  EXPECT_EQ(StartupCode("abc"), 0u);
}

TEST(PgWire, TooLargeAndMalformed) {
  const std::string frame =
    TypedFrame(PQ_MSG_QUERY, std::string_view{"abcdef", 6});
  const auto too_large = ParseFrame(frame, FrameKind::Typed, 5);
  EXPECT_EQ(too_large.status, FrameStatus::TooLarge);

  std::string bad;
  bad.push_back(PQ_MSG_QUERY);
  char length[4];
  absl::big_endian::Store32(length, 3);
  bad.append(length, 4);
  const auto malformed = ParseFrame(bad, FrameKind::Typed, kMax);
  EXPECT_EQ(malformed.status, FrameStatus::Malformed);
}

TEST(PgWire, FrontendMessages) {
  duckdb::message::Buffer out{64, 1024};
  WriteSslRequest(out);
  const StartupParameter parameters[] = {{"user", "u"}, {"database", "d"}};
  WriteStartupMessage(out, (3 << 16) | 2, parameters);
  WriteQuery(out, "SELECT 1");
  WritePasswordMessage(out, "secret");
  WriteSaslInitialResponse(out, "SCRAM-SHA-256", "n,,n=,r=x");
  WriteSaslResponse(out, "c=biws");
  WriteCopyData(out, "row");
  WriteCopyDone(out);
  WriteCopyFail(out, "stop");
  const uint32_t types[] = {23};
  WriteParse(out, "s", "SELECT $1", types);
  const std::string_view values[] = {"7", std::string_view{}};
  const int16_t formats[] = {0};
  const int16_t result_formats[] = {1};
  WriteBind(
    out, "p", "s",
    {.values = values, .formats = formats, .result_formats = result_formats});
  WriteDescribe(out, 'S', "s");
  WriteExecute(out, "p", 10);
  WriteEmptyFrame(out, PQ_MSG_SYNC);
  const auto bytes = Bytes(out);
  std::string_view rest{bytes};

  auto untyped = ParseFrame(rest, FrameKind::Startup, kMax);
  ASSERT_EQ(untyped.status, FrameStatus::Ok);
  EXPECT_EQ(StartupCode(untyped.payload), uint32_t{NEGOTIATE_SSL_CODE});
  rest.remove_prefix(untyped.consumed);

  untyped = ParseFrame(rest, FrameKind::Startup, kMax);
  ASSERT_EQ(untyped.status, FrameStatus::Ok);
  EXPECT_EQ(StartupCode(untyped.payload), (3u << 16) | 2);
  EXPECT_EQ(untyped.payload.substr(4),
            std::string_view("user\0u\0database\0d\0\0", 19));
  rest.remove_prefix(untyped.consumed);

  const auto next = [&](char type) {
    const auto frame = ParseFrame(rest, FrameKind::Typed, kMax);
    EXPECT_EQ(frame.status, FrameStatus::Ok);
    EXPECT_EQ(frame.type, type);
    rest.remove_prefix(frame.consumed);
    return std::string{frame.payload};
  };
  EXPECT_EQ(next(PQ_MSG_QUERY), std::string("SELECT 1\0", 9));
  EXPECT_EQ(next(PQ_MSG_PASSWORD_MESSAGE), std::string("secret\0", 7));
  EXPECT_EQ(next(PQ_MSG_SASL_INITIAL_RESPONSE),
            std::string("SCRAM-SHA-256\0\0\0\0\x09n,,n=,r=x", 27));
  EXPECT_EQ(next(PQ_MSG_SASL_RESPONSE), "c=biws");
  EXPECT_EQ(next(PQ_MSG_COPY_DATA), "row");
  EXPECT_EQ(next(PQ_MSG_COPY_DONE), "");
  EXPECT_EQ(next(PQ_MSG_COPY_FAIL), std::string("stop\0", 5));
  EXPECT_EQ(next(PQ_MSG_PARSE),
            std::string("s\0SELECT $1\0\0\x01\0\0\0\x17", 18));
  EXPECT_EQ(next(PQ_MSG_BIND), std::string("p\0s\0\0\x01\0\0\0\x02\0\0\0\x01"
                                           "7\xff\xff\xff\xff\0\x01\0\x01",
                                           23));
  EXPECT_EQ(next(PQ_MSG_DESCRIBE), std::string("Ss\0", 3));
  EXPECT_EQ(next(PQ_MSG_EXECUTE), std::string("p\0\0\0\0\x0a", 6));
  EXPECT_EQ(next(PQ_MSG_SYNC), "");
  EXPECT_TRUE(rest.empty());
}

TEST(PgWire, UnnamedAndEmptyValues) {
  duckdb::message::Buffer out{64, 1024};
  WriteParse(out, {}, "SELECT 1", {});
  const std::string_view values[] = {std::string_view{"", 0}};
  WriteBind(out, {}, {}, {.values = values});
  WriteDescribe(out, 'P', {});
  WriteExecute(out, {}, 0);
  WriteCopyData(out, {});
  WriteSaslResponse(out, {});
  WriteSaslInitialResponse(out, "OAUTHBEARER", {});
  WriteQuery(out, {});
  const auto bytes = Bytes(out);
  std::string_view rest{bytes};
  const auto next = [&](char type) {
    const auto frame = ParseFrame(rest, FrameKind::Typed, kMax);
    EXPECT_EQ(frame.status, FrameStatus::Ok);
    EXPECT_EQ(frame.type, type);
    rest.remove_prefix(frame.consumed);
    return std::string{frame.payload};
  };
  EXPECT_EQ(next(PQ_MSG_PARSE), std::string("\0SELECT 1\0\0\0", 12));
  EXPECT_EQ(next(PQ_MSG_BIND), std::string("\0\0\0\0\0\x01\0\0\0\0\0\0", 12));
  EXPECT_EQ(next(PQ_MSG_DESCRIBE), std::string("P\0", 2));
  EXPECT_EQ(next(PQ_MSG_EXECUTE), std::string("\0\0\0\0\0", 5));
  EXPECT_EQ(next(PQ_MSG_COPY_DATA), "");
  EXPECT_EQ(next(PQ_MSG_SASL_RESPONSE), "");
  EXPECT_EQ(next(PQ_MSG_SASL_INITIAL_RESPONSE),
            std::string("OAUTHBEARER\0\0\0\0\0", 16));
  EXPECT_EQ(next(PQ_MSG_QUERY), std::string("\0", 1));
  EXPECT_TRUE(rest.empty());
}

TEST(PgWire, ParseErrorResponse) {
  const auto body = Diagnostic({{'S', "ERROR"},
                                {'C', "42P01"},
                                {'M', "relation \"x\" does not exist"},
                                {'D', "detail"},
                                {'H', "hint"},
                                {'W', "context"},
                                {'X', "ignored"}});
  const auto error = ParseErrorResponse(body);
  EXPECT_EQ(error.errcode, ERRCODE_UNDEFINED_TABLE);
  EXPECT_EQ(error.errmsg, "relation \"x\" does not exist");
  EXPECT_EQ(error.errdetail, "detail");
  EXPECT_EQ(error.errhint, "hint");
  EXPECT_EQ(error.context, "context");
  EXPECT_TRUE(error.remote);
  EXPECT_EQ(ParseErrorResponse(Diagnostic({{'C', "bad"}})).errcode,
            ERRCODE_INTERNAL_ERROR);
}

std::string Caret(size_t indent) { return std::string(indent, ' ') + "^\n"; }

TEST(PgWire, FormatDiagnosticLikeLibpq) {
  EXPECT_EQ(
    FormatDiagnostic(Diagnostic({{'S', "ERROR"},
                                 {'M',
                                  "UNION types boolean and integer cannot "
                                  "be matched"},
                                 {'P', "26"}}),
                     "SELECT true UNION SELECT 1"),
    "ERROR:  UNION types boolean and integer cannot be matched\n"
    "LINE 1: SELECT true UNION SELECT 1\n" +
      Caret(33));
  EXPECT_EQ(FormatDiagnostic(
              Diagnostic({{'S', "ERROR"},
                          {'M', "operator does not exist: integer == integer"},
                          {'P', "10"},
                          {'H', "No operator matches."}}),
              "SELECT 1 == 1"),
            "ERROR:  operator does not exist: integer == integer\n"
            "LINE 1: SELECT 1 == 1\n" +
              Caret(17) + "HINT:  No operator matches.\n");
  EXPECT_EQ(FormatDiagnostic(Diagnostic({{'S', "FATAL"},
                                         {'M', "no such role"},
                                         {'D', "detail"},
                                         {'W', "while connecting"}}),
                             {}),
            "FATAL:  no such role\nDETAIL:  detail\nCONTEXT:  while "
            "connecting\n");
  EXPECT_EQ(FormatDiagnostic(
              Diagnostic({{'S', "ERROR"}, {'M', "bad"}, {'P', "3"}}), {}),
            "ERROR:  bad at character 3\n");
  EXPECT_EQ(
    FormatDiagnostic(
      Diagnostic(
        {{'S', "ERROR"}, {'M', "inner"}, {'p', "8"}, {'q', "SELECT 1/0"}}),
      "SELECT f()"),
    "ERROR:  inner\nLINE 1: SELECT 1/0\n" + Caret(15) + "QUERY:  SELECT 1/0\n");
  EXPECT_EQ(
    FormatDiagnostic(Diagnostic({{'S', "ERROR"}, {'M', "m"}, {'P', "12"}}),
                     "SELECT 1,\n\tx\r\nFROM t"),
    "ERROR:  m\nLINE 2:  x\n" + Caret(9));
  EXPECT_EQ(
    FormatDiagnostic(Diagnostic({{'S', "ERROR"}, {'M', "m"}, {'P', "99"}}),
                     "SELECT 1"),
    "ERROR:  m\n");
  EXPECT_EQ(FormatDiagnostic(Diagnostic({{'M', "m"}, {'P', "x"}}), "SELECT"),
            "m\n");
}

TEST(PgWire, FormatDiagnosticTruncatesLongLines) {
  std::string query = "SELECT ";
  for (int i = 0; i < 30; ++i) {
    query += "column_name, ";
  }
  query += "oops FROM t";
  ASSERT_EQ(query.find("oops"), 397);
  EXPECT_EQ(
    FormatDiagnostic(Diagnostic({{'S', "ERROR"}, {'M', "m"}, {'P', "398"}}),
                     query),
    "ERROR:  m\nLINE 1: ..." + query.substr(347, 60) + "...\n" + Caret(61));

  const std::string head = "SELECT oops, " + std::string(60, 'y');
  EXPECT_EQ(FormatDiagnostic(
              Diagnostic({{'S', "ERROR"}, {'M', "m"}, {'P', "8"}}), head),
            "ERROR:  m\nLINE 1: " + head.substr(0, 60) + "...\n" + Caret(15));

  std::string wide = "SELECT '";
  std::string tail;
  for (int i = 0; i < 40; ++i) {
    wide += "\xe6\x97\xa5";
    if (i >= 13) {
      tail += "\xe6\x97\xa5";
    }
  }
  wide += "' + x";
  EXPECT_EQ(FormatDiagnostic(
              Diagnostic({{'S', "ERROR"}, {'M', "m"}, {'P', "53"}}), wide),
            "ERROR:  m\nLINE 1: ..." + tail + "' + x\n" + Caret(69));
}

TEST(PgWire, ReaderStopsAtTheFirstMissingByte) {
  const std::string message{"\x01\x02\x03name\0\xff\xfftail", 14};
  WireReader reader{message};
  EXPECT_EQ(reader.Read<char>(), 1);
  EXPECT_EQ(reader.Read<uint16_t>(), 0x0203);
  EXPECT_EQ(reader.Text(), "name");
  EXPECT_EQ(reader.Read<int16_t>(), -1);
  EXPECT_EQ(reader.Take(2), "ta");
  EXPECT_EQ(reader.Rest(), "il");
  EXPECT_TRUE(reader.Ok());
  EXPECT_EQ(reader.Read<uint32_t>(), 0u);
  EXPECT_FALSE(reader.Ok());
  EXPECT_EQ(reader.Rest(), "");
  EXPECT_EQ(reader.Read<char>(), 0);
  EXPECT_FALSE(reader.Ok());

  WireReader unterminated{"name"};
  EXPECT_EQ(unterminated.Text(), "");
  EXPECT_FALSE(unterminated.Ok());
  WireReader empty{""};
  EXPECT_EQ(empty.Take(0), "");
  EXPECT_TRUE(empty.Ok());
}

TEST(PgWire, ReaderReadsSeveralValuesOrNone) {
  const std::string message{"\0\0\0\7\0\x2a\0\0\0\1\0\0\0\2\0\0\0", 17};
  WireReader reader{message};
  uint32_t type = 0;
  int16_t size = 0;
  EXPECT_TRUE(reader.Read(type, size));
  EXPECT_EQ(type, 7u);
  EXPECT_EQ(size, 42);
  EXPECT_EQ(reader.ReadList<uint32_t>(2), (std::vector<uint32_t>{1, 2}));
  EXPECT_TRUE(reader.ReadList<uint32_t>(0).empty());
  EXPECT_TRUE(reader.Ok());
  EXPECT_EQ(reader.Left(), 3u);
  EXPECT_FALSE(reader.Read(type));
  EXPECT_FALSE(reader.Ok());
  EXPECT_EQ(type, 7u);

  WireReader cut{message};
  EXPECT_TRUE(cut.ReadList<uint32_t>(5).empty());
  EXPECT_FALSE(cut.Ok());
}

TEST(PgWire, ReaderTakesFieldsBehindTheirLength) {
  const std::string message{
    "\0\0\0\3abc\xff\xff\xff\xff\0\0\0\0\1\2\3\4\0\0\0\1x", 24};
  WireReader reader{message};
  std::string_view field;
  EXPECT_EQ(reader.Field(field), WireField::Value);
  EXPECT_EQ(field, "abc");
  EXPECT_EQ(reader.Field(field), WireField::Null);
  EXPECT_EQ(reader.Field(field), WireField::Value);
  EXPECT_EQ(field, "");
  EXPECT_EQ(reader.Field<4>(field), WireField::Value);
  EXPECT_EQ(field, "x");
  EXPECT_EQ(reader.Left(), 0u);
  EXPECT_TRUE(reader.Ok());

  for (const std::string_view malformed : {
         std::string_view{""},
         std::string_view{"\0\0\0", 3},
         std::string_view{"\0\0\0\2x", 5},
         std::string_view{"\x7f\xff\xff\xffx", 5},
         std::string_view{"\xff\xff\xff\xfex", 5},
       }) {
    WireReader cut{malformed};
    EXPECT_EQ(cut.Field(field), WireField::Malformed);
    EXPECT_FALSE(cut.Ok());
  }
}

}  // namespace
}  // namespace irs::pg
