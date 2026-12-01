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

#include "pg/copy_batch_builder.h"

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <cstring>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

#include "pg/copy_binary.h"

namespace sdb::pg {

void ThrowCopyFormat(std::string_view message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG(message));
}

void ThrowBinaryFieldCount(int16_t fields, size_t expected) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
    ERR_MSG("row field count is ", fields, ", expected ", expected));
}

size_t BinaryCopyHeaderExtension(std::string_view header) {
  constexpr size_t kLengthAt = kPgCopySignature.size() + sizeof(int32_t);
  if (header.substr(0, kPgCopySignature.size()) != kPgCopySignature) {
    ThrowCopyFormat("COPY file signature not recognized");
  }
  if (header.size() < kLengthAt) {
    ThrowCopyFormat("invalid COPY file header (missing flags)");
  }
  const auto flags =
    absl::big_endian::Load32(header.data() + kPgCopySignature.size());
  if ((flags & (1U << 16)) != 0) {
    ThrowCopyFormat("invalid COPY file header (WITH OIDS)");
  }
  if (((flags & ~(1U << 16)) >> 16) != 0) {
    ThrowCopyFormat("unrecognized critical flags in COPY file header");
  }
  if (header.size() < kPgCopyHeader.size()) {
    ThrowCopyFormat("invalid COPY file header (missing length)");
  }
  const auto ext =
    static_cast<int32_t>(absl::big_endian::Load32(header.data() + kLengthAt));
  if (ext < 0) {
    ThrowCopyFormat("invalid COPY file header (missing length)");
  }
  return static_cast<size_t>(ext);
}

BinaryStop StepBinaryRow(std::string_view bytes, size_t& pos,
                         std::span<const int32_t> widths) noexcept {
  const char* const data = bytes.data();
  const size_t size = bytes.size();
  if (size - pos < sizeof(int16_t)) {
    return BinaryStop::More;
  }
  const auto fields =
    static_cast<int16_t>(absl::big_endian::Load16(data + pos));
  if (fields < 0) {
    return fields == kPgCopyTrailer ? BinaryStop::Trailer
                                    : BinaryStop::NegativeCount;
  }
  if (!widths.empty() && static_cast<size_t>(fields) != widths.size()) {
    return BinaryStop::Width;
  }
  auto at = pos + sizeof(int16_t);
  for (int16_t field = 0; field < fields; ++field) {
    if (size - at < sizeof(int32_t)) {
      return BinaryStop::More;
    }
    const auto length =
      static_cast<int32_t>(absl::big_endian::Load32(data + at));
    at += sizeof(int32_t);
    if (length == kPgCopyNull) {
      continue;
    }
    if (length < 0) {
      return BinaryStop::NegativeLength;
    }
    if (!widths.empty() && widths[field] >= 0 && length != widths[field]) {
      return BinaryStop::Width;
    }
    if (size - at < static_cast<size_t>(length)) {
      return BinaryStop::More;
    }
    at += static_cast<size_t>(length);
  }
  pos = at;
  return BinaryStop::Row;
}

BinaryStop WalkBinaryRows(std::string_view bytes, size_t& pos,
                          size_t limit) noexcept {
  while (pos < limit) {
    if (const auto stop = StepBinaryRow(bytes, pos, {});
        stop != BinaryStop::Row) {
      return stop;
    }
  }
  return BinaryStop::More;
}

CopyBatch& CopyBatchBuilder::Current() {
  if (!_batch) {
    _batch = std::make_unique<CopyBatch>();
  }
  return *_batch;
}

std::unique_ptr<CopyBatch> CopyBatchBuilder::Take() {
  return std::move(_batch);
}

bool CopyBatchBuilder::AddRows(std::string_view rows, bool stable) {
  if (rows.empty()) {
    return false;
  }
  if (stable) {
    Current().AddView(rows);
  } else {
    Current().AddOwned(std::string{rows});
  }
  return stable;
}

bool CopyBatchBuilder::Feed(std::string_view bytes, bool stable) {
  if (_format == CopyBatchFormat::Binary) {
    return FeedBinary(bytes, stable);
  }
  return AddRows(bytes, stable);
}

void CopyBatchBuilder::EndAt(std::string_view bytes, size_t pos,
                             BinaryStop stop) {
  switch (stop) {
    case BinaryStop::Trailer:
      if (pos + sizeof(int16_t) != bytes.size()) {
        ThrowCopyFormat("received copy data after EOF marker");
      }
      _partial.clear();
      _open = false;
      _ended = true;
      return;
    case BinaryStop::NegativeCount:
      ThrowBinaryFieldCount(
        static_cast<int16_t>(absl::big_endian::Load16(bytes.data() + pos)),
        _expected_fields);
    case BinaryStop::NegativeLength:
      ThrowCopyFormat("invalid field size");
    case BinaryStop::Row:
    case BinaryStop::More:
    case BinaryStop::Width:
      return;
  }
}

bool CopyBatchBuilder::FeedBinary(std::string_view bytes, bool stable) {
  if (_ended) {
    if (!bytes.empty()) {
      ThrowCopyFormat("received copy data after EOF marker");
    }
    return false;
  }
  size_t pos = 0;
  if (_open) {
    const size_t had = _partial.size();
    _partial.append(bytes);
    size_t end = 0;
    const auto stop = StepBinaryRow(_partial, end, {});
    if (stop == BinaryStop::More) {
      return false;
    }
    if (stop != BinaryStop::Row) {
      EndAt(_partial, 0, stop);
      return false;
    }
    pos = end - had;
    _partial.resize(end);
    Current().AddOwned(std::exchange(_partial, {}));
    _open = false;
  }
  const size_t from = pos;
  const auto stop = WalkBinaryRows(bytes, pos, bytes.size());
  const bool viewed =
    pos != from && AddRows(bytes.substr(from, pos - from), stable);
  if (stop == BinaryStop::More) {
    if (pos != bytes.size()) {
      _open = true;
      _partial.assign(bytes.substr(pos));
    }
    return viewed;
  }
  EndAt(bytes, pos, stop);
  return viewed;
}

void CopyBatchBuilder::Finish() {
  if (_format != CopyBatchFormat::Binary || !_open) {
    return;
  }
  if (_partial.size() >= sizeof(int16_t)) {
    const auto fields =
      static_cast<int16_t>(absl::big_endian::Load16(_partial.data()));
    if (static_cast<size_t>(fields) != _expected_fields) {
      ThrowBinaryFieldCount(fields, _expected_fields);
    }
  }
  ThrowCopyFormat("unexpected EOF in COPY data");
}

}  // namespace sdb::pg
