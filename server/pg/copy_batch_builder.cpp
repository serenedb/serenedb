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
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                  ERR_MSG("COPY FROM: ", message));
}

size_t BinaryCopyHeaderExtension(std::string_view header) {
  if (header.substr(0, kPgCopySignature.size()) != kPgCopySignature) {
    ThrowCopyFormat("invalid PGCOPY signature");
  }
  const auto flags = absl::big_endian::Load32(header.data() + 11);
  if ((flags & (1U << 16)) != 0) {
    ThrowCopyFormat("invalid COPY file header (WITH OIDS)");
  }
  if (((flags & ~(1U << 16)) >> 16) != 0) {
    ThrowCopyFormat("unrecognized critical flags in COPY file header");
  }
  const auto ext =
    static_cast<int32_t>(absl::big_endian::Load32(header.data() + 15));
  if (ext < 0) {
    ThrowCopyFormat("invalid COPY file header (missing length)");
  }
  return static_cast<size_t>(ext);
}

size_t BinaryRowEnd(std::string_view bytes, size_t pos,
                    std::span<const int32_t> widths) noexcept {
  const char* const data = bytes.data();
  const size_t size = bytes.size();
  if (size - pos < sizeof(int16_t)) {
    return std::string_view::npos;
  }
  const auto fields =
    static_cast<int16_t>(absl::big_endian::Load16(data + pos));
  if (fields < 0) {
    return std::string_view::npos;
  }
  SDB_ASSERT(widths.empty() || static_cast<size_t>(fields) == widths.size());
  pos += sizeof(int16_t);
  for (int16_t field = 0; field < fields; ++field) {
    if (size - pos < sizeof(int32_t)) {
      return std::string_view::npos;
    }
    const auto length =
      static_cast<int32_t>(absl::big_endian::Load32(data + pos));
    pos += sizeof(int32_t);
    if (length == kPgCopyNull) {
      continue;
    }
    if (length < 0 ||
        (!widths.empty() && widths[field] >= 0 && length != widths[field]) ||
        size - pos < static_cast<size_t>(length)) {
      return std::string_view::npos;
    }
    pos += static_cast<size_t>(length);
  }
  return pos;
}

size_t WalkBinaryRows(std::string_view bytes, size_t pos,
                      size_t limit) noexcept {
  while (pos < limit) {
    const auto end = BinaryRowEnd(bytes, pos, {});
    if (end == std::string_view::npos) {
      return pos;
    }
    pos = end;
  }
  return pos;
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

size_t CopyBatchBuilder::FeedHeader(std::string_view bytes) {
  size_t pos = 0;
  if (_header.size() < kPgCopyHeader.size()) {
    pos = std::min(kPgCopyHeader.size() - _header.size(), bytes.size());
    _header.append(bytes.data(), pos);
    if (_header.size() < kPgCopyHeader.size()) {
      return pos;
    }
    _skip = BinaryCopyHeaderExtension(_header);
  }
  const auto take = std::min(_skip, bytes.size() - pos);
  _skip -= take;
  pos += take;
  _header_done = _skip == 0;
  return pos;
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
  if (!_header_done) {
    pos = FeedHeader(bytes);
    if (!_header_done) {
      return false;
    }
  }
  if (_ended) {
    if (pos != bytes.size()) {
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
      if (const auto end = WalkBinaryRows(bytes, pos, bytes.size());
          end != pos) {
        if (run_begin == kNone) {
          run_begin = pos;
        }
        run_end = end;
        pos = end;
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
          ThrowCopyFormat("negative field count");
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
          ThrowCopyFormat("negative field length");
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
  if (_format != CopyBatchFormat::Binary) {
    return;
  }
  if (!_header_done) {
    ThrowCopyFormat("invalid PGCOPY signature");
  }
  if (_open) {
    ThrowCopyFormat("truncated row");
  }
}

}  // namespace sdb::pg
