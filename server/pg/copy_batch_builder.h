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

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "pg/copy_binary.h"
#include "pg/copy_in_batches.h"

namespace sdb::pg {

enum class BinaryStop : uint8_t {
  Row,
  More,
  Trailer,
  NegativeCount,
  NegativeLength,
  FieldCount,
  Width,
};

struct NoBinaryField {
  void operator()(size_t, std::string_view) const noexcept {}
};

template<typename Field = NoBinaryField>
BinaryStop StepBinaryRow(std::string_view bytes, size_t& pos, size_t columns,
                         std::span<const int32_t> widths, Field&& field = {},
                         size_t* need = nullptr) noexcept {
  const char* const data = bytes.data();
  const size_t size = bytes.size();
  const auto more = [&](size_t want) {
    if (need) {
      *need = want;
    }
    return BinaryStop::More;
  };
  if (size - pos < sizeof(int16_t)) {
    return more(pos + sizeof(int16_t));
  }
  const auto fields =
    static_cast<int16_t>(absl::big_endian::Load16(data + pos));
  if (fields < 0) {
    return fields == kPgCopyTrailer ? BinaryStop::Trailer
                                    : BinaryStop::NegativeCount;
  }
  if (columns != 0 && static_cast<size_t>(fields) != columns) {
    return widths.empty() ? BinaryStop::FieldCount : BinaryStop::Width;
  }
  auto at = pos + sizeof(int16_t);
  for (int16_t column = 0; column < fields; ++column) {
    if (size - at < sizeof(int32_t)) {
      return more(at + sizeof(int32_t));
    }
    const auto length =
      static_cast<int32_t>(absl::big_endian::Load32(data + at));
    at += sizeof(int32_t);
    if (length == kPgCopyNull) {
      field(static_cast<size_t>(column), std::string_view{});
      continue;
    }
    if (length < 0) {
      return BinaryStop::NegativeLength;
    }
    if (!widths.empty() && widths[column] >= 0 && length != widths[column]) {
      return BinaryStop::Width;
    }
    if (size - at < static_cast<size_t>(length)) {
      return more(at + static_cast<size_t>(length));
    }
    field(static_cast<size_t>(column),
          std::string_view{data + at, static_cast<size_t>(length)});
    at += static_cast<size_t>(length);
  }
  pos = at;
  return BinaryStop::Row;
}

BinaryStop WalkBinaryRows(std::string_view bytes, size_t& pos,
                          size_t limit) noexcept;

std::exception_ptr BinaryStopError(BinaryStop stop, std::string_view bytes,
                                   size_t pos, size_t columns);

size_t BinaryCopyHeaderExtension(std::string_view header);

[[noreturn]] void ThrowCopyFormat(std::string_view message);
[[noreturn]] void ThrowBinaryFieldCount(int16_t fields, size_t expected);

enum class CopyBatchFormat : uint8_t {
  Binary,
  Raw,
};

class CopyBatchBuilder {
 public:
  explicit CopyBatchBuilder(CopyBatchFormat format,
                            size_t target_bytes = kCopyBatchBytes)
    : _format{format}, _target{target_bytes} {}

  bool Feed(std::string_view bytes, bool stable);
  bool AddRows(std::string_view rows, bool stable);
  void Finish();
  void ExpectFields(size_t fields) noexcept { _expected_fields = fields; }
  std::string_view Partial() const noexcept {
    return _open ? std::string_view{_partial} : std::string_view{};
  }
  bool Ready() const noexcept { return Full(); }
  bool HasRows() const noexcept { return _batch && !_batch->Empty(); }
  bool Ended() const noexcept { return _ended; }
  std::unique_ptr<CopyBatch> Take();

 private:
  bool Full() const noexcept { return _batch && _batch->bytes >= _target; }
  CopyBatch& Current();
  bool FeedBinary(std::string_view bytes, bool stable);
  size_t FinishPartial(std::string_view bytes);
  void EndAt(std::string_view bytes, size_t pos, BinaryStop stop);

  const CopyBatchFormat _format;
  const size_t _target;
  std::unique_ptr<CopyBatch> _batch;
  std::string _partial;
  size_t _expected_fields = 0;
  bool _open = false;
  bool _ended = false;
};

}  // namespace sdb::pg
