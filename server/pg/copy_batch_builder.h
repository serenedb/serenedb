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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "pg/copy_in_batches.h"

namespace sdb::pg {

enum class BinaryStop : uint8_t {
  Row,
  More,
  Trailer,
  NegativeCount,
  NegativeLength,
  Width,
};

BinaryStop StepBinaryRow(std::string_view bytes, size_t& pos,
                         std::span<const int32_t> widths) noexcept;

BinaryStop WalkBinaryRows(std::string_view bytes, size_t& pos,
                          size_t limit) noexcept;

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
  enum class Field : uint8_t {
    Count,
    Length,
    Data,
  };

  bool Full() const noexcept { return _batch && _batch->bytes >= _target; }
  CopyBatch& Current();
  bool FeedBinary(std::string_view bytes, bool stable);
  bool Gather(std::string_view bytes, size_t& pos, size_t need);

  const CopyBatchFormat _format;
  const size_t _target;
  std::unique_ptr<CopyBatch> _batch;
  std::string _partial;
  std::array<char, 4> _scratch{};
  size_t _have = 0;
  size_t _skip = 0;
  size_t _field = 0;
  size_t _fields = 0;
  size_t _expected_fields = 0;
  Field _state = Field::Count;
  bool _open = false;
  bool _ended = false;
};

}  // namespace sdb::pg
