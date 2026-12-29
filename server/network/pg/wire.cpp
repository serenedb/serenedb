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

#include "server/network/pg/wire.hpp"

#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/network/pg/protocol.hpp"

namespace irs::pg {
namespace {

constexpr int kDisplaySize = 60;
constexpr int kMinRightCut = 10;

using duckdb::message::Writer;

struct Diagnostic {
  std::string_view severity;
  std::string_view message;
  std::string_view detail;
  std::string_view hint;
  std::string_view position;
  std::string_view internal_position;
  std::string_view internal_query;
  std::string_view context;
};

Diagnostic ParseDiagnostic(std::string_view body) {
  Diagnostic result;
  while (body.size() > 1) {
    const char field = body.front();
    body.remove_prefix(1);
    const auto end = body.find('\0');
    const auto value = body.substr(0, end);
    body.remove_prefix(end == std::string_view::npos ? body.size() : end + 1);
    switch (field) {
      case 'S':
        result.severity = value;
        break;
      case 'M':
        result.message = value;
        break;
      case 'D':
        result.detail = value;
        break;
      case 'H':
        result.hint = value;
        break;
      case 'P':
        result.position = value;
        break;
      case 'p':
        result.internal_position = value;
        break;
      case 'q':
        result.internal_query = value;
        break;
      case 'W':
        result.context = value;
        break;
      default:
        break;
    }
  }
  return result;
}

size_t CharLength(std::string_view text, size_t at) {
  const auto lead = static_cast<uint8_t>(text[at]);
  size_t length = 1;
  if ((lead & 0xE0) == 0xC0) {
    length = 2;
  } else if ((lead & 0xF0) == 0xE0) {
    length = 3;
  } else if ((lead & 0xF8) == 0xF0) {
    length = 4;
  }
  return std::min(length, text.size() - at);
}

int CharWidth(std::string_view text, size_t at, size_t length) {
  if (length == 1) {
    return 1;
  }
  int size = static_cast<int>(length);
  const auto codepoint =
    irs::utf8_utils::Utf8ToCodepoint(text.data() + at, size, length);
  return codepoint >= 0 &&
             irs::utf8_utils::CharWidth(static_cast<uint32_t>(codepoint)) == 2
           ? 2
           : 1;
}

int TextWidth(std::string_view text) {
  int width = 0;
  for (size_t at = 0; at < text.size();) {
    const auto length = CharLength(text, at);
    width += CharWidth(text, at, length);
    at += length;
  }
  return width;
}

void AppendPosition(std::string& out, std::string_view query, int location) {
  if (--location < 0) {
    return;
  }
  std::vector<size_t> offsets;
  std::vector<int> columns;
  size_t offset = 0;
  int column = 0;
  int line = 1;
  int begin = 0;
  int end = -1;
  int character = 0;
  for (; offset < query.size() && query[offset] != '\0'; ++character) {
    offsets.push_back(offset);
    columns.push_back(column);
    const char c = query[offset];
    if (c == '\r' || c == '\n') {
      if (character < location) {
        if (c == '\r' || character == 0 ||
            query[offsets[character - 1]] != '\r') {
          ++line;
        }
        begin = character + 1;
      } else {
        end = character;
        break;
      }
    }
    const auto length = CharLength(query, offset);
    column += CharWidth(query, offset, length);
    offset += length;
  }
  if (end < 0) {
    end = character;
    offsets.push_back(offset);
    columns.push_back(column);
  }
  if (location > character) {
    return;
  }
  bool begin_cut = false;
  bool end_cut = false;
  if (columns[end] - columns[begin] > kDisplaySize) {
    if (columns[begin] + kDisplaySize >= columns[location] + kMinRightCut) {
      while (columns[end] - columns[begin] > kDisplaySize) {
        --end;
      }
      end_cut = true;
    } else {
      while (columns[location] + kMinRightCut < columns[end]) {
        --end;
        end_cut = true;
      }
      while (columns[end] - columns[begin] > kDisplaySize) {
        ++begin;
        begin_cut = true;
      }
    }
  }
  const auto prefix_start = out.size();
  absl::StrAppend(&out, "LINE ", line, ": ");
  if (begin_cut) {
    out += "...";
  }
  const int indent = TextWidth(std::string_view{out}.substr(prefix_start)) +
                     columns[location] - columns[begin];
  const auto text_start = out.size();
  out.append(query.substr(offsets[begin], offsets[end] - offsets[begin]));
  std::replace(out.begin() + static_cast<ptrdiff_t>(text_start), out.end(),
               '\t', ' ');
  if (end_cut) {
    out += "...";
  }
  out += '\n';
  out.append(static_cast<size_t>(indent), ' ');
  out += "^\n";
}

void WriteBytes(Writer& w, std::string_view value) {
  if (!value.empty()) {
    w.Write(value);
  }
}

void WriteStrings(Writer& w, std::string_view value) {
  WriteBytes(w, value);
  w.Write(kNull);
}

}  // namespace

FrameResult ParseFrame(std::string_view input, FrameKind kind,
                       uint32_t max_len) noexcept {
  const size_t offset = kind == FrameKind::Typed ? 1 : 0;
  if (input.size() < offset + 4) {
    return {.status = FrameStatus::NeedMore};
  }
  const uint32_t length = absl::big_endian::Load32(input.data() + offset);
  if (length < 4) {
    return {.status = FrameStatus::Malformed};
  }
  if (length > max_len) {
    return {.status = FrameStatus::TooLarge};
  }
  const size_t total = offset + length;
  if (input.size() < total) {
    return {.status = FrameStatus::NeedMore};
  }
  return {
    .payload = input.substr(offset + 4, length - 4),
    .consumed = total,
    .type = kind == FrameKind::Typed ? input[0] : '\0',
    .status = FrameStatus::Ok,
  };
}

uint32_t StartupCode(std::string_view payload) noexcept {
  if (payload.size() < 4) {
    return 0;
  }
  return absl::big_endian::Load32(payload.data());
}

void WriteEmptyFrame(duckdb::message::Buffer& out, char type) {
  Writer w{out};
  auto* data = w.Alloc(kFrameHeader);
  data[0] = static_cast<uint8_t>(type);
  absl::big_endian::Store32(data + kFrameTag, kInt32);
  w.Commit(false);
}

void WriteSslRequest(duckdb::message::Buffer& out) {
  WriteUntypedFrame(out, [](Writer& w) {
    absl::big_endian::Store32(w.Alloc(kInt32), NEGOTIATE_SSL_CODE);
  });
}

void WriteCancelRequest(duckdb::message::Buffer& out,
                        std::string_view backend_key) {
  WriteUntypedFrame(out, [&](Writer& w) {
    absl::big_endian::Store32(w.Alloc(kInt32), CANCEL_REQUEST_CODE);
    w.Write(backend_key);
  });
}

void WriteStartupMessage(duckdb::message::Buffer& out, uint32_t version,
                         std::span<const StartupParameter> parameters) {
  WriteUntypedFrame(out, [&](Writer& w) {
    absl::big_endian::Store32(w.Alloc(kInt32), version);
    for (const auto& [name, value] : parameters) {
      WriteStrings(w, name);
      WriteStrings(w, value);
    }
    w.Write(kNull);
  });
}

void WriteQuery(duckdb::message::Buffer& out, std::string_view query) {
  WriteFrame(out, PQ_MSG_QUERY, [&](Writer& w) { WriteStrings(w, query); });
}

void WritePasswordMessage(duckdb::message::Buffer& out,
                          std::string_view password) {
  WriteFrame(out, PQ_MSG_PASSWORD_MESSAGE,
             [&](Writer& w) { WriteStrings(w, password); });
}

void WriteSaslInitialResponse(duckdb::message::Buffer& out,
                              std::string_view mechanism,
                              std::string_view data) {
  WriteFrame(out, PQ_MSG_SASL_INITIAL_RESPONSE, [&](Writer& w) {
    WriteStrings(w, mechanism);
    absl::big_endian::Store32(w.Alloc(kInt32),
                              static_cast<int32_t>(data.size()));
    WriteBytes(w, data);
  });
}

void WriteSaslResponse(duckdb::message::Buffer& out, std::string_view data) {
  WriteFrame(out, PQ_MSG_SASL_RESPONSE,
             [&](Writer& w) { WriteBytes(w, data); });
}

void WriteCopyData(duckdb::message::Buffer& out, std::string_view data) {
  WriteFrame(out, PQ_MSG_COPY_DATA, [&](Writer& w) { WriteBytes(w, data); });
}

void WriteCopyDone(duckdb::message::Buffer& out) {
  WriteEmptyFrame(out, PQ_MSG_COPY_DONE);
}

void WriteCopyFail(duckdb::message::Buffer& out, std::string_view message) {
  WriteFrame(out, PQ_MSG_COPY_FAIL,
             [&](Writer& w) { WriteStrings(w, message); });
}

void WriteParse(duckdb::message::Buffer& out, std::string_view statement,
                std::string_view query, std::span<const uint32_t> types) {
  WriteFrame(out, PQ_MSG_PARSE, [&](Writer& w) {
    WriteStrings(w, statement);
    WriteStrings(w, query);
    absl::big_endian::Store16(w.Alloc(kInt16),
                              static_cast<uint16_t>(types.size()));
    for (const auto type : types) {
      absl::big_endian::Store32(w.Alloc(kInt32), type);
    }
  });
}

void WriteBind(duckdb::message::Buffer& out, std::string_view portal,
               std::string_view statement, const BindParameters& parameters) {
  WriteFrame(out, PQ_MSG_BIND, [&](Writer& w) {
    WriteStrings(w, portal);
    WriteStrings(w, statement);
    absl::big_endian::Store16(w.Alloc(kInt16),
                              static_cast<uint16_t>(parameters.formats.size()));
    for (const auto format : parameters.formats) {
      absl::big_endian::Store16(w.Alloc(kInt16), static_cast<uint16_t>(format));
    }
    absl::big_endian::Store16(w.Alloc(kInt16),
                              static_cast<uint16_t>(parameters.values.size()));
    for (const auto value : parameters.values) {
      if (!value.data()) {
        absl::big_endian::Store32(w.Alloc(kInt32), static_cast<uint32_t>(-1));
        continue;
      }
      absl::big_endian::Store32(w.Alloc(kInt32),
                                static_cast<uint32_t>(value.size()));
      WriteBytes(w, value);
    }
    absl::big_endian::Store16(
      w.Alloc(kInt16), static_cast<uint16_t>(parameters.result_formats.size()));
    for (const auto format : parameters.result_formats) {
      absl::big_endian::Store16(w.Alloc(kInt16), static_cast<uint16_t>(format));
    }
  });
}

void WriteDescribe(duckdb::message::Buffer& out, char kind,
                   std::string_view name) {
  WriteFrame(out, PQ_MSG_DESCRIBE, [&](Writer& w) {
    w.Write({&kind, 1});
    WriteStrings(w, name);
  });
}

void WriteExecute(duckdb::message::Buffer& out, std::string_view portal,
                  int32_t max_rows) {
  WriteFrame(out, PQ_MSG_EXECUTE, [&](Writer& w) {
    WriteStrings(w, portal);
    absl::big_endian::Store32(w.Alloc(kInt32), static_cast<uint32_t>(max_rows));
  });
}

SqlErrorData ParseErrorResponse(std::string_view body) {
  SqlErrorData error;
  error.errcode = ERRCODE_INTERNAL_ERROR;
  while (body.size() > 1) {
    const char field = body.front();
    body.remove_prefix(1);
    const auto end = body.find('\0');
    const auto value = body.substr(0, end);
    body.remove_prefix(end == std::string_view::npos ? body.size() : end + 1);
    switch (field) {
      case 'C':
        if (value.size() == 5) {
          error.errcode =
            MAKE_SQLSTATE(value[0], value[1], value[2], value[3], value[4]);
        }
        break;
      case 'M':
        error.errmsg = value;
        break;
      case 'D':
        error.errdetail = value;
        break;
      case 'H':
        error.errhint = value;
        break;
      case 'W':
        error.context = value;
        break;
      default:
        break;
    }
  }
  return error;
}

std::string FormatDiagnostic(std::string_view body, std::string_view query) {
  const auto diagnostic = ParseDiagnostic(body);
  std::string out;
  if (!diagnostic.severity.empty()) {
    absl::StrAppend(&out, diagnostic.severity, ":  ");
  }
  out += diagnostic.message;
  int location = 0;
  const auto locate = [&](std::string_view text, std::string_view position) {
    if (text.empty()) {
      absl::StrAppend(&out, " at character ", position);
    } else if (!absl::SimpleAtoi(position, &location)) {
      location = 0;
    }
    query = text;
  };
  if (!diagnostic.position.empty()) {
    locate(query, diagnostic.position);
  } else if (!diagnostic.internal_position.empty()) {
    locate(diagnostic.internal_query, diagnostic.internal_position);
  }
  out += '\n';
  if (location > 0) {
    AppendPosition(out, query, location);
  }
  if (!diagnostic.detail.empty()) {
    absl::StrAppend(&out, "DETAIL:  ", diagnostic.detail, "\n");
  }
  if (!diagnostic.hint.empty()) {
    absl::StrAppend(&out, "HINT:  ", diagnostic.hint, "\n");
  }
  if (!diagnostic.internal_query.empty()) {
    absl::StrAppend(&out, "QUERY:  ", diagnostic.internal_query, "\n");
  }
  if (!diagnostic.context.empty()) {
    absl::StrAppend(&out, "CONTEXT:  ", diagnostic.context, "\n");
  }
  return out;
}

}  // namespace irs::pg
