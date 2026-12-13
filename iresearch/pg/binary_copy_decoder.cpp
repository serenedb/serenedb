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

#include <algorithm>
#include <bit>
#include <iresearch/formats/copy_fields.hpp>
#include <iresearch/pg/binary_copy_decoder.hpp>
#include <iresearch/pg/copy_batch_builder.hpp>
#include <iresearch/pg/copy_binary.hpp>
#include <iresearch/pg/input_error.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <utility>

namespace irs::pg {
namespace {

constexpr size_t kWords = STANDARD_VECTOR_SIZE / 64;
constexpr size_t kFieldBudget = size_t{1} << 20;

size_t FirstSet(const uint64_t* words, size_t count) {
  for (size_t word = 0; word < count; ++word) {
    if (words[word] != 0) {
      return word * 64 + static_cast<size_t>(std::countr_zero(words[word]));
    }
  }
  return count * 64;
}

}  // namespace

size_t DecodeFields(DeserializationFunction<ColumnSink> decoder,
                    DeserializeContext& context,
                    std::span<const std::string_view> fields,
                    duckdb::Vector& output, duckdb::idx_t at,
                    std::span<uint64_t> failed) {
  const auto words = (fields.size() + 63) / 64;
  std::fill_n(failed.begin(), words, 0);
  context.column_error = nullptr;
  if (decoder(context, fields, output, at, failed.data()) == 0) {
    return fields.size();
  }
  return FirstSet(failed.data(), words);
}

BinaryCopyDecoder::BinaryCopyDecoder(duckdb::ClientContext& context,
                                     std::span<const duckdb::LogicalType> types,
                                     std::span<const duckdb::column_t> outputs,
                                     duckdb::PushedFilters* filters,
                                     size_t row_number)
  : _failed(kWords),
    _outputs(types.size(), kNoColumn),
    _row_number{row_number},
    _max_field_rows{
      std::clamp<size_t>(kFieldBudget / std::max<size_t>(types.size(), 1), 1,
                         STANDARD_VECTOR_SIZE)},
    _starts(STANDARD_VECTOR_SIZE),
    _filters{filters} {
  _sources.assign(outputs.size(), kNoColumn);
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (outputs[i] < _outputs.size()) {
      _outputs[outputs[i]] = i;
      _sources[i] = outputs[i];
    }
  }
  for (size_t column = 0; column < types.size(); ++column) {
    if (_outputs[column] != kNoColumn && pg::ReceivesText(types[column])) {
      _texts.push_back(column);
    }
  }
  if (_filters) {
    _gathered.resize(STANDARD_VECTOR_SIZE);
  }
  _decoders.reserve(types.size());
  for (const auto& type : types) {
    _decoders.push_back(
      pg::GetDeserialization<pg::ColumnSink>(type, pg::VarFormat::Binary));
  }
  pg::FillDeserializeContext(context, _dctx);
}

void BinaryCopyDecoder::ReserveFields(size_t rows) {
  if (rows <= _field_rows) {
    return;
  }
  _field_rows = std::min(std::bit_ceil(rows), _max_field_rows);
  _fields.assign(_decoders.size() * _field_rows, {});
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
  if (!batch.segments.empty() && batch.segments.front().empty()) {
    NextSegment();
  }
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
                       const CopyRowError& error, std::string_view position) {
  pg::ThrowInContext(
    error.error,
    duckdb::CopyContext(target.source, position,
                        error.column == kNoColumn
                          ? std::string_view{}
                          : std::string_view{target.names[error.column]},
                        false, {}));
}

size_t BinaryCopyDecoder::Walk(size_t max_rows) {
  const auto columns = _decoders.size();
  const auto& segments = _batch->segments;
  size_t rows = 0;
  while (rows < max_rows && _segment != segments.size()) {
    const auto data = segments[_segment];
    const auto at = _pos;
    _starts[rows] =
      _row_starts.empty()
        ? static_cast<int64_t>(_batch->offset + _segment_base + at)
        : _row_starts[_next_start];
    const auto stop = pg::StepBinaryRow(
      data, _pos, columns, {}, [&](size_t column, std::string_view field) {
        Column(column, rows + 1)[rows] = field;
      });
    if (stop != pg::BinaryStop::Row) {
      _walk_error = pg::BinaryStopError(
        stop == pg::BinaryStop::Trailer ? pg::BinaryStop::More : stop, data, at,
        columns);
      break;
    }
    if (!_row_starts.empty()) {
      ++_next_start;
    }
    ++rows;
    if (_pos == data.size()) {
      NextSegment();
    }
  }
  return rows;
}

void BinaryCopyDecoder::NextSegment() noexcept {
  const auto& segments = _batch->segments;
  do {
    _segment_base += segments[_segment].size();
    _pos = 0;
  } while (++_segment != segments.size() && segments[_segment].empty());
}

duckdb::idx_t BinaryCopyDecoder::Decode(duckdb::DataChunk& output,
                                        duckdb::idx_t row, size_t rows) {
  size_t first_row = rows;
  size_t first_column = 0;
  std::exception_ptr first_error;
  for (size_t column = 0; column < _decoders.size(); ++column) {
    const auto out = _outputs[column];
    if (out == kNoColumn) {
      continue;
    }
    if (const auto at =
          DecodeFields(_decoders[column], _dctx, Column(column, rows),
                       output.data[out], row, _failed);
        at < first_row) {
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
                      : pg::SqlError(ERRCODE_INVALID_BINARY_REPRESENTATION,
                                     "incorrect binary data format"),
          first_column);
  return 0;
}

duckdb::idx_t BinaryCopyDecoder::DecodeFiltered(duckdb::DataChunk& output,
                                                size_t rows) {
  size_t first_row = rows;
  size_t first_column = 0;
  std::exception_ptr first_error;
  const auto write = [&](duckdb::idx_t out,
                         const duckdb::SelectionVector* sources, size_t n) {
    if (out == _row_number) {
      WriteRowNumbers(output.data[out], 0, n, sources);
      return;
    }
    const auto column = _sources[out];
    if (column == kNoColumn) {
      return;
    }
    auto fields = Column(column, rows);
    if (sources) {
      for (size_t i = 0; i < n; ++i) {
        _gathered[i] = fields[sources->get_index(i)];
      }
      fields = {_gathered.data(), n};
    } else {
      fields = fields.first(n);
    }
    const auto failed = DecodeFields(_decoders[column], _dctx, fields,
                                     output.data[out], 0, _failed);
    if (failed == n) {
      return;
    }
    const auto source = sources ? sources->get_index(failed) : failed;
    if (source < first_row) {
      first_row = source;
      first_column = column;
      first_error = std::exchange(_dctx.column_error, nullptr);
    }
  };
  const auto kept = _filters->Scan(
    output, rows,
    [&](duckdb::idx_t out, const duckdb::SelectionVector* sources,
        duckdb::idx_t n) { write(out, sources, n); });
  if (kept != 0) {
    const auto* survivors = kept < rows ? &_filters->Rows() : nullptr;
    for (duckdb::idx_t out = 0; out < output.ColumnCount(); ++out) {
      if (!_filters->Filters(out)) {
        write(out, survivors, kept);
      }
    }
  }
  if (first_row == rows) {
    return kept;
  }
  FailRow(_lines + first_row,
          first_error ? std::move(first_error)
                      : pg::SqlError(ERRCODE_INVALID_BINARY_REPRESENTATION,
                                     "incorrect binary data format"),
          first_column);
  return 0;
}

duckdb::idx_t BinaryCopyDecoder::Parse(duckdb::DataChunk& output,
                                       duckdb::idx_t row) {
  const auto min_row = sizeof(int16_t) + _decoders.size() * sizeof(int32_t);
  while (row < STANDARD_VECTOR_SIZE && !Exhausted() && !Failed() &&
         !(_filters && row != 0)) {
    const auto left = _batch->bytes - _segment_base - _pos;
    ReserveFields(std::min<size_t>(
      {STANDARD_VECTOR_SIZE - row, _max_field_rows, left / min_row + 1}));
    auto rows = Walk(std::min<size_t>(STANDARD_VECTOR_SIZE - row, _field_rows));
    size_t bad_column = kNoColumn;
    std::string_view bad_field;
    for (const auto column : _texts) {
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
      const auto decoded =
        _filters ? DecodeFiltered(output, rows) : Decode(output, row, rows);
      if (_filters && decoded == 0) {
        output.Reset();
      }
      if (Failed()) {
        break;
      }
      row += decoded;
      _lines += rows;
    }
    if (bad_column != kNoColumn) {
      FailRow(_lines, pg::InvalidUtf8Error(bad_field), bad_column);
      break;
    }
    if (_walk_error) {
      FailRow(_lines, std::exchange(_walk_error, nullptr), kNoColumn);
    }
  }
  return row;
}

}  // namespace irs::pg
