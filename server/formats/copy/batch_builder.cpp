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

#include "server/formats/copy/batch_builder.hpp"

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <cstring>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/binary/header.hpp"

namespace irs::pg {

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

BinaryStop WalkBinaryRows(std::string_view bytes, size_t& pos,
                          size_t limit) noexcept {
  while (pos < limit) {
    if (const auto stop = StepBinaryRow(bytes, pos, 0, {});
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

std::span<char> CopyBatchBuilder::Writable() {
  if (_writable.empty()) {
    constexpr size_t kBlock = 64 * 1024;
    auto& buffer = Current().owned.emplace_back();
    buffer.resize_and_overwrite(kBlock + duckdb::message::kChunkPadding,
                                [](char*, size_t size) { return size; });
    _writable = {buffer.data(), kBlock};
  }
  return _writable;
}

std::unique_ptr<CopyBatch> CopyBatchBuilder::Take() {
  _writable = {};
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

std::exception_ptr BinaryStopError(BinaryStop stop, std::string_view bytes,
                                   size_t pos, size_t columns) {
  const auto rest = bytes.size() - pos;
  try {
    switch (stop) {
      case BinaryStop::Trailer:
        if (rest != sizeof(int16_t)) {
          ThrowCopyFormat("received copy data after EOF marker");
        }
        return nullptr;
      case BinaryStop::NegativeCount:
      case BinaryStop::FieldCount:
        ThrowBinaryFieldCount(
          static_cast<int16_t>(absl::big_endian::Load16(bytes.data() + pos)),
          columns);
      case BinaryStop::NegativeLength:
        ThrowCopyFormat("invalid field size");
      case BinaryStop::More:
        if (rest == 0) {
          return nullptr;
        }
        if (rest >= sizeof(int16_t)) {
          const auto fields =
            static_cast<int16_t>(absl::big_endian::Load16(bytes.data() + pos));
          if (static_cast<size_t>(fields) != columns) {
            ThrowBinaryFieldCount(fields, columns);
          }
        }
        ThrowCopyFormat("unexpected EOF in COPY data");
      case BinaryStop::Row:
      case BinaryStop::Width:
        return nullptr;
    }
  } catch (...) {
    return std::current_exception();
  }
  return nullptr;
}

void CopyBatchBuilder::EndAt(std::string_view bytes, size_t pos,
                             BinaryStop stop) {
  if (auto error = BinaryStopError(stop, bytes, pos, _expected_fields)) {
    std::rethrow_exception(error);
  }
  if (stop == BinaryStop::Trailer) {
    _partial.clear();
    _open = false;
    _ended = true;
  }
}

size_t CopyBatchBuilder::FinishPartial(std::string_view bytes) {
  const auto before = _partial.size();
  const auto size = before + bytes.size();
  _partial.resize_and_overwrite(size + duckdb::message::kChunkPadding,
                                [&](char* data, size_t) {
                                  bytes.copy(data + before, bytes.size());
                                  return size;
                                });
  size_t end = 0;
  const auto stop = StepBinaryRow(_partial, end, 0, {});
  if (stop == BinaryStop::Row) {
    _partial.resize(end);
    Current().AddOwned(std::exchange(_partial, {}));
    _open = false;
    return end - before;
  }
  if (stop != BinaryStop::More) {
    EndAt(_partial, 0, stop);
  }
  return bytes.size();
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
    pos = FinishPartial(bytes);
    if (_open || _ended) {
      if (_ended && pos != bytes.size()) {
        ThrowCopyFormat("received copy data after EOF marker");
      }
      return false;
    }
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
  std::rethrow_exception(
    BinaryStopError(BinaryStop::More, _partial, 0, _expected_fields));
}

}  // namespace irs::pg
