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

#include "formats/binary_copy_decoder.h"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/formats/copy_fields.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <source_location>
#include <utility>

#include "pg/copy_binary.h"
#include "pg/input_error.h"

namespace sdb::formats {
namespace {

constexpr size_t kWords = STANDARD_VECTOR_SIZE / 64;

template<typename... Args>
std::exception_ptr CopyError(int code, Args&&... message) {
  return std::make_exception_ptr(irs::SqlException{
    SQL_ERROR_DATA(ERR_CODE(code), ERR_MSG(std::forward<Args>(message)...)),
    std::source_location::current()});
}

size_t FirstSet(const uint64_t* words, size_t count) {
  for (size_t word = 0; word < count; ++word) {
    if (words[word] != 0) {
      return word * 64 + static_cast<size_t>(std::countr_zero(words[word]));
    }
  }
  return count * 64;
}

}  // namespace

BinaryCopyDecoder::BinaryCopyDecoder(duckdb::ClientContext& context,
                                     pg::CopyInTarget target,
                                     std::span<const duckdb::column_t> outputs,
                                     duckdb::PushedFilters* filters,
                                     size_t row_number)
  : _target{std::move(target)},
    _fields(_target.types.size() * STANDARD_VECTOR_SIZE),
    _failed(kWords),
    _outputs(_target.types.size(), kNoColumn),
    _row_number{row_number},
    _starts(STANDARD_VECTOR_SIZE),
    _filters{filters} {
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (outputs[i] < _outputs.size()) {
      _outputs[outputs[i]] = i;
    }
  }
  if (_filters) {
    _gathered.resize(STANDARD_VECTOR_SIZE);
  }
  _decoders.reserve(_target.types.size());
  for (const auto& type : _target.types) {
    _decoders.push_back(
      pg::GetDeserialization<pg::ColumnSink>(type, pg::VarFormat::Binary));
  }
  pg::FillDeserializeContext(context, _dctx);
}

void BinaryCopyDecoder::Start(const pg::CopyBatch& batch,
                              std::span<const int64_t> row_starts) {
  _batch = &batch;
  _row_starts = row_starts;
  _next_start = 0;
  _seq = batch.seq;
  _segment = 0;
  _pos = 0;
  _lines = 0;
  _segment_base = 0;
}

void BinaryCopyDecoder::WriteRowNumbers(
  duckdb::Vector& target, duckdb::idx_t at, size_t rows,
  const duckdb::SelectionVector* sources) const {
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(target);
  for (size_t i = 0; i < rows; ++i) {
    data[at + i] = _starts[sources ? sources->get_index(i) : i];
  }
}

void BinaryCopyDecoder::FailRow(uint64_t record, std::exception_ptr error,
                                size_t column) {
  SDB_ASSERT(!Failed());
  _error =
    CopyRowError{.error = std::move(error), .record = record, .column = column};
}

void ThrowCopyRowError(const pg::CopyInTarget& target,
                       const CopyRowError& error, uint64_t line) {
  auto context = absl::StrCat(target.source, ", line ", line);
  if (error.column != kNoColumn) {
    absl::StrAppend(&context, ", column ", target.names[error.column]);
  }
  pg::ThrowInContext(error.error, std::move(context));
}

size_t BinaryCopyDecoder::Walk(std::string_view data, size_t max_rows) {
  constexpr size_t kFieldCountBytes = sizeof(int16_t);
  constexpr size_t kFieldLengthBytes = sizeof(int32_t);
  const auto columns = _decoders.size();
  const char* p = data.data() + _pos;
  const char* const end = data.data() + data.size();
  size_t rows = 0;
  const auto base = _batch->offset + _segment_base;
  while (rows < max_rows && p != end) {
    _starts[rows] = _row_starts.empty()
                      ? static_cast<int64_t>(base + (p - data.data()))
                      : _row_starts[_next_start++];
    const auto fields = static_cast<int16_t>(absl::big_endian::Load16(p));
    if (static_cast<size_t>(fields) != columns) {
      _bad_fields = fields;
      break;
    }
    p += kFieldCountBytes;
    for (size_t column = 0; column < columns; ++column) {
      const auto length = static_cast<int32_t>(absl::big_endian::Load32(p));
      p += kFieldLengthBytes;
      auto& field = Column(column, rows + 1)[rows];
      if (length == pg::kPgCopyNull) {
        field = {};
        continue;
      }
      field = {p, static_cast<size_t>(length)};
      p += length;
    }
    ++rows;
  }
  _pos = static_cast<size_t>(p - data.data());
  return rows;
}

duckdb::idx_t BinaryCopyDecoder::Decode(duckdb::DataChunk& output,
                                        duckdb::idx_t row, size_t rows) {
  const auto words = (rows + 63) / 64;
  size_t first_row = rows;
  size_t first_column = 0;
  std::exception_ptr first_error;
  for (size_t column = 0; column < _decoders.size(); ++column) {
    const auto out = _outputs[column];
    if (out == kNoColumn) {
      continue;
    }
    std::fill_n(_failed.begin(), words, 0);
    _dctx.column_error = nullptr;
    if (_decoders[column](_dctx, Column(column, rows), output.data[out], row,
                          _failed.data()) == 0) {
      continue;
    }
    if (const auto at = FirstSet(_failed.data(), words); at < first_row) {
      first_row = at;
      first_column = column;
      first_error = std::exchange(_dctx.column_error, nullptr);
    }
  }
  if (_row_number != kNoColumn) {
    WriteRowNumbers(output.data[_row_number], row, rows, nullptr);
  }
  if (first_row == rows) {
    return rows;
  }
  FailRow(_lines + first_row,
          first_error ? std::move(first_error)
                      : CopyError(ERRCODE_INVALID_BINARY_REPRESENTATION,
                                  "incorrect binary data format"),
          first_column);
  return 0;
}

duckdb::idx_t BinaryCopyDecoder::DecodeFiltered(duckdb::DataChunk& output,
                                                duckdb::idx_t row,
                                                size_t rows) {
  size_t first_row = rows;
  size_t first_column = 0;
  std::exception_ptr first_error;
  const auto decode = [&](size_t column, std::span<std::string_view> fields,
                          duckdb::Vector& target, duckdb::idx_t at,
                          const duckdb::SelectionVector* sources) {
    const auto words = (fields.size() + 63) / 64;
    std::fill_n(_failed.begin(), words, 0);
    _dctx.column_error = nullptr;
    if (_decoders[column](_dctx, fields, target, at, _failed.data()) == 0) {
      return;
    }
    const auto failed = FirstSet(_failed.data(), words);
    const auto source = sources ? sources->get_index(failed) : failed;
    if (source < first_row) {
      first_row = source;
      first_column = column;
      first_error = std::exchange(_dctx.column_error, nullptr);
    }
  };
  if (_filtered.ColumnCount() == 0) {
    _filtered.Initialize(duckdb::Allocator::DefaultAllocator(),
                         output.GetTypes());
  }
  _filtered.Reset();
  for (size_t column = 0; column < _decoders.size(); ++column) {
    const auto out = _outputs[column];
    if (out != kNoColumn && _filters->Filters(out)) {
      decode(column, Column(column, rows), _filtered.data[out], 0, nullptr);
      duckdb::FlatVector::SetSize(_filtered.data[out], duckdb::count_t(rows));
    }
  }
  const bool numbers_filtered =
    _row_number != kNoColumn && _filters->Filters(_row_number);
  if (numbers_filtered) {
    WriteRowNumbers(_filtered.data[_row_number], 0, rows, nullptr);
    duckdb::FlatVector::SetSize(_filtered.data[_row_number],
                                duckdb::count_t(rows));
  }
  const auto kept = _filters->Scan(_filtered, rows);
  const auto* survivors = kept < rows ? &_filters->Rows() : nullptr;
  if (numbers_filtered) {
    duckdb::VectorOperations::Copy(_filtered.data[_row_number],
                                   output.data[_row_number], kept, 0, row);
  } else if (_row_number != kNoColumn) {
    WriteRowNumbers(output.data[_row_number], row, kept, survivors);
  }
  for (size_t column = 0; column < _decoders.size(); ++column) {
    const auto out = _outputs[column];
    if (out == kNoColumn) {
      continue;
    }
    if (_filters->Filters(out)) {
      duckdb::VectorOperations::Copy(_filtered.data[out], output.data[out],
                                     kept, 0, row);
      continue;
    }
    auto fields = Column(column, rows);
    if (survivors) {
      for (size_t i = 0; i < kept; ++i) {
        _gathered[i] = fields[survivors->get_index(i)];
      }
      fields = {_gathered.data(), kept};
    }
    decode(column, fields, output.data[out], row, survivors);
  }
  if (first_row == rows) {
    return kept;
  }
  FailRow(_lines + first_row,
          first_error ? std::move(first_error)
                      : CopyError(ERRCODE_INVALID_BINARY_REPRESENTATION,
                                  "incorrect binary data format"),
          first_column);
  return 0;
}

duckdb::idx_t BinaryCopyDecoder::Parse(duckdb::DataChunk& output,
                                       duckdb::idx_t row) {
  const auto& segments = _batch->segments;
  while (row < STANDARD_VECTOR_SIZE && _segment != segments.size() &&
         !Failed()) {
    const auto data = segments[_segment];
    if (_pos == data.size()) {
      _segment_base += data.size();
      ++_segment;
      _pos = 0;
      continue;
    }
    _bad_fields = -1;
    auto rows = Walk(data, STANDARD_VECTOR_SIZE - row);
    size_t bad_column = kNoColumn;
    std::string_view bad_field;
    for (size_t column = 0; column < _decoders.size(); ++column) {
      if (_outputs[column] == kNoColumn ||
          _target.types[column].id() != duckdb::LogicalTypeId::VARCHAR) {
        continue;
      }
      const auto fields = Column(column, rows);
      for (size_t r = 0; r < rows; ++r) {
        if (fields[r].data() && !duckdb::CopyValidText(fields[r])) {
          rows = r;
          bad_column = column;
          bad_field = fields[r];
          break;
        }
      }
    }
    if (rows != 0) {
      const auto decoded = _filters ? DecodeFiltered(output, row, rows)
                                    : Decode(output, row, rows);
      if (Failed()) {
        break;
      }
      row += decoded;
      _lines += rows;
    }
    if (bad_column != kNoColumn) {
      FailRow(_lines,
              CopyError(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE,
                        duckdb::CopyInvalidUtf8(bad_field)),
              bad_column);
      break;
    }
    if (_bad_fields != -1) {
      FailRow(_lines,
              CopyError(ERRCODE_BAD_COPY_FILE_FORMAT, "row field count is ",
                        _bad_fields, ", expected ", _decoders.size()),
              kNoColumn);
    }
  }
  return row;
}

}  // namespace sdb::formats
