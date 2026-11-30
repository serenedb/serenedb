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

bool CopyBatchBuilder::Gather(std::string_view bytes, size_t& pos,
                              size_t need) {
  const auto take = std::min(need - _have, bytes.size() - pos);
  std::memcpy(_scratch.data() + _have, bytes.data() + pos, take);
  _have += take;
  pos += take;
  return _have == need;
}

bool CopyBatchBuilder::FeedBinary(std::string_view bytes, bool stable) {
  size_t pos = 0;
  if (_ended) {
    if (!bytes.empty()) {
      ThrowCopyFormat("received copy data after EOF marker");
    }
    return false;
  }
  constexpr size_t kNone = std::string_view::npos;
  size_t row_begin = _open ? kNone : pos;
  size_t run_begin = kNone;
  size_t run_end = kNone;
  const auto complete = [&] {
    if (row_begin == kNone) {
      _partial.append(bytes.data(), pos);
      Current().AddOwned(std::exchange(_partial, {}));
    } else {
      if (run_begin == kNone) {
        run_begin = row_begin;
      }
      run_end = pos;
    }
    _open = false;
    row_begin = pos;
  };
  while (pos < bytes.size()) {
    if (!_open) {
      const auto from = pos;
      WalkBinaryRows(bytes, pos, bytes.size());
      if (pos != from) {
        if (run_begin == kNone) {
          run_begin = from;
        }
        run_end = pos;
        row_begin = pos;
        continue;
      }
      _open = true;
      _state = Field::Count;
      _have = 0;
      row_begin = pos;
    }
    switch (_state) {
      case Field::Count: {
        if (!Gather(bytes, pos, sizeof(int16_t))) {
          break;
        }
        const auto fields =
          static_cast<int16_t>(absl::big_endian::Load16(_scratch.data()));
        if (fields == kPgCopyTrailer) {
          if (pos != bytes.size()) {
            ThrowCopyFormat("received copy data after EOF marker");
          }
          _partial.clear();
          _open = false;
          _ended = true;
          return run_begin != kNone &&
                 AddRows(bytes.substr(run_begin, run_end - run_begin), stable);
        }
        if (fields < 0) {
          ThrowBinaryFieldCount(fields, _expected_fields);
        }
        _fields = static_cast<size_t>(fields);
        _field = 0;
        _have = 0;
        _state = Field::Length;
        if (_fields == 0) {
          complete();
        }
        break;
      }
      case Field::Length: {
        if (!Gather(bytes, pos, sizeof(int32_t))) {
          break;
        }
        const auto length =
          static_cast<int32_t>(absl::big_endian::Load32(_scratch.data()));
        _have = 0;
        if (length == kPgCopyNull || length == 0) {
          if (++_field == _fields) {
            complete();
          }
          break;
        }
        if (length < 0) {
          ThrowCopyFormat("invalid field size");
        }
        _skip = static_cast<size_t>(length);
        _state = Field::Data;
        break;
      }
      case Field::Data: {
        const auto take = std::min(_skip, bytes.size() - pos);
        _skip -= take;
        pos += take;
        if (_skip != 0) {
          break;
        }
        _state = Field::Length;
        if (++_field == _fields) {
          complete();
        }
        break;
      }
    }
  }
  const bool viewed =
    run_begin != kNone &&
    AddRows(bytes.substr(run_begin, run_end - run_begin), stable);
  if (!_open) {
    return viewed;
  }
  if (row_begin == kNone) {
    _partial.append(bytes);
  } else {
    _partial.assign(bytes.substr(row_begin));
  }
  return viewed;
}

void CopyBatchBuilder::Finish() {
  if (_format != CopyBatchFormat::Binary || !_open) {
    return;
  }
  if (_state != Field::Count && _fields != _expected_fields) {
    ThrowBinaryFieldCount(static_cast<int16_t>(_fields), _expected_fields);
  }
  ThrowCopyFormat("unexpected EOF in COPY data");
}

}  // namespace sdb::pg
