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

#include <absl/base/internal/endian.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/error/sql_error.hpp"

namespace irs::pg {

enum class FrameStatus : uint8_t {
  Ok,
  NeedMore,
  TooLarge,
  Malformed,
};

enum class FrameKind : uint8_t {
  Startup,
  Typed,
};

struct FrameResult {
  std::string_view payload;
  size_t consumed = 0;
  char type = 0;
  FrameStatus status = FrameStatus::NeedMore;
};

FrameResult ParseFrame(std::string_view input, FrameKind kind,
                       uint32_t max_len) noexcept;

enum class WireField : uint8_t {
  Malformed,
  Null,
  Value,
};

class WireReader {
 public:
  explicit WireReader(std::string_view message) noexcept
    : _at{message.data()}, _end{message.data() + message.size()} {}

  bool Ok() const noexcept { return _ok; }
  size_t Left() const noexcept { return static_cast<size_t>(_end - _at); }
  std::string_view Rest() const noexcept { return {_at, _end}; }

  std::string_view Take(size_t size) noexcept {
    if (Left() < size) [[unlikely]] {
      return Fail();
    }
    return {std::exchange(_at, _at + size), size};
  }

  std::string_view Text() noexcept {
    const auto size = Rest().find('\0');
    if (size == std::string_view::npos) [[unlikely]] {
      return Fail();
    }
    return {std::exchange(_at, _at + size + 1), size};
  }

  template<typename T>
  T Read() noexcept {
    if (Left() < sizeof(T)) [[unlikely]] {
      Fail();
      return {};
    }
    return absl::big_endian::Load<T>(std::exchange(_at, _at + sizeof(T)));
  }

  template<typename... T>
  bool Read(T&... values) noexcept {
    constexpr size_t kSize = (sizeof(T) + ...);
    if (Left() < kSize) [[unlikely]] {
      Fail();
      return false;
    }
    const char* at = std::exchange(_at, _at + kSize);
    ((values = absl::big_endian::Load<T>(std::exchange(at, at + sizeof(T)))),
     ...);
    return true;
  }

  template<size_t Skipped = 0>
  IRS_FORCE_INLINE WireField Field(std::string_view& value) noexcept {
    constexpr size_t kHeader = Skipped + sizeof(int32_t);
    if (Left() < kHeader) [[unlikely]] {
      Fail();
      return WireField::Malformed;
    }
    const auto size = absl::big_endian::Load<int32_t>(
      std::exchange(_at, _at + kHeader) + Skipped);
    if (size == -1) {
      return WireField::Null;
    }
    if (Left() < static_cast<size_t>(size)) [[unlikely]] {
      Fail();
      return WireField::Malformed;
    }
    value = {std::exchange(_at, _at + size), static_cast<size_t>(size)};
    return WireField::Value;
  }

  template<typename T, typename Value = T>
  std::vector<Value> ReadList(size_t count) {
    const auto list = Take(count * sizeof(T));
    std::vector<Value> values;
    values.reserve(list.size() / sizeof(T));
    for (size_t at = 0; at != list.size(); at += sizeof(T)) {
      values.push_back(absl::big_endian::Load<T>(list.data() + at));
    }
    return values;
  }

 private:
  std::string_view Fail() noexcept {
    _at = _end;
    _ok = false;
    return {};
  }

  const char* _at;
  const char* _end;
  bool _ok = true;
};

[[noreturn]] void ThrowMalformed(std::string_view message);

inline void RequireRead(const WireReader& reader, std::string_view message) {
  if (!reader.Ok()) [[unlikely]] {
    ThrowMalformed(message);
  }
}

uint32_t StartupCode(std::string_view payload) noexcept;

inline constexpr std::string_view kNull{"\0", 1};
inline constexpr size_t kFrameTag = 1;
inline constexpr size_t kInt16 = 2;
inline constexpr size_t kInt32 = 4;
inline constexpr size_t kFrameHeader = kFrameTag + kInt32;

template<typename Body>
void WriteFrame(duckdb::message::Buffer& out, char type, Body&& body) {
  duckdb::message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kFrameHeader);
  std::forward<Body>(body)(w);
  prefix[0] = static_cast<uint8_t>(type);
  absl::big_endian::Store32(
    prefix + kFrameTag, static_cast<int32_t>(w.Written() - start - kFrameTag));
  w.Commit(false);
}

template<typename Body>
void WriteUntypedFrame(duckdb::message::Buffer& out, Body&& body) {
  duckdb::message::Writer w{out};
  const auto start = w.Written();
  auto* prefix = w.Alloc(kInt32);
  std::forward<Body>(body)(w);
  absl::big_endian::Store32(prefix, static_cast<int32_t>(w.Written() - start));
  w.Commit(false);
}

void WriteEmptyFrame(duckdb::message::Buffer& out, char type);

struct StartupParameter {
  std::string_view name;
  std::string_view value;
};

void WriteSslRequest(duckdb::message::Buffer& out);
void WriteCancelRequest(duckdb::message::Buffer& out,
                        std::string_view backend_key);
void WriteStartupMessage(duckdb::message::Buffer& out, uint32_t version,
                         std::span<const StartupParameter> parameters);
void WriteQuery(duckdb::message::Buffer& out, std::string_view query);
void WritePasswordMessage(duckdb::message::Buffer& out,
                          std::string_view password);
void WriteSaslInitialResponse(duckdb::message::Buffer& out,
                              std::string_view mechanism,
                              std::string_view data);
void WriteSaslResponse(duckdb::message::Buffer& out, std::string_view data);
void WriteCopyData(duckdb::message::Buffer& out, std::string_view data);
void WriteCopyDone(duckdb::message::Buffer& out);
void WriteCopyFail(duckdb::message::Buffer& out, std::string_view message);
void WriteParse(duckdb::message::Buffer& out, std::string_view statement,
                std::string_view query, std::span<const uint32_t> types);

struct BindParameters {
  std::span<const std::string_view> values;
  std::span<const int16_t> formats;
  std::span<const int16_t> result_formats;
};

void WriteBind(duckdb::message::Buffer& out, std::string_view portal,
               std::string_view statement, const BindParameters& parameters);
void WriteDescribe(duckdb::message::Buffer& out, char kind,
                   std::string_view name);
void WriteExecute(duckdb::message::Buffer& out, std::string_view portal,
                  int32_t max_rows);

SqlErrorData ParseErrorResponse(std::string_view body);

std::string FormatDiagnostic(std::string_view body, std::string_view query);

}  // namespace irs::pg
