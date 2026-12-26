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

#include <cstddef>
#include <cstdint>
#include <exception>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/pushed_filters.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/pg/copy_in_batches.hpp>
#include <iresearch/pg/deserialize.hpp>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace irs::pg {

inline constexpr size_t kNoColumn = std::numeric_limits<size_t>::max();

struct CopyRowError {
  std::exception_ptr error;
  uint64_t record = 0;
  size_t column = kNoColumn;
};

size_t DecodeFields(DeserializationFunction<ColumnSink> decoder,
                    DeserializeContext& context,
                    std::span<const std::string_view> fields,
                    duckdb::Vector& output, duckdb::idx_t at,
                    std::span<uint64_t> failed);

[[noreturn]] void ThrowCopyRowError(const pg::CopyInTarget& target,
                                    const CopyRowError& error,
                                    std::string_view position);

class BinaryCopyDecoder {
 public:
  BinaryCopyDecoder(duckdb::ClientContext& context,
                    std::span<const duckdb::LogicalType> types,
                    std::span<const duckdb::column_t> outputs,
                    duckdb::PushedFilters* filters = nullptr,
                    size_t row_number = kNoColumn);

  static size_t WalkRows(size_t columns) noexcept;

  void Start(const pg::CopyBatch& batch,
             std::span<const int64_t> row_starts = {});
  bool Active() const noexcept { return static_cast<bool>(_batch); }
  bool Exhausted() const noexcept {
    return _segment == _batch->segments.size();
  }
  uint64_t Seq() const noexcept { return _seq; }
  void Stop() noexcept { _batch = nullptr; }
  duckdb::idx_t Parse(duckdb::DataChunk& output, duckdb::idx_t row);

  DeserializeContext& Context() noexcept { return _dctx; }
  void TrustText() noexcept { _dctx.trusted_text = true; }
  bool Failed() const noexcept { return static_cast<bool>(_error.error); }
  const CopyRowError& Error() const noexcept { return _error; }
  uint64_t Lines() const noexcept { return _lines; }

 private:
  std::span<std::string_view> Column(size_t column, size_t rows) noexcept {
    return {_fields.data() + column * _field_rows, rows};
  }
  void ReserveFields(size_t rows);
  size_t Walk(size_t max_rows);
  void NextSegment() noexcept;
  duckdb::idx_t Decode(duckdb::DataChunk& output, duckdb::idx_t row,
                       size_t rows);
  duckdb::idx_t DecodeFiltered(duckdb::DataChunk& output, size_t rows);
  void WriteRowNumbers(duckdb::Vector& target, duckdb::idx_t at, size_t rows,
                       const duckdb::SelectionVector* sources) const;
  void FailRow(uint64_t record, std::exception_ptr error, size_t column);

  std::vector<pg::DeserializationFunction<pg::ColumnSink>> _decoders;
  pg::DeserializeContext _dctx;
  std::vector<std::string_view> _fields;
  std::vector<uint64_t> _failed;
  std::vector<size_t> _outputs;
  std::vector<size_t> _sources;
  size_t _row_number;
  size_t _max_field_rows;
  size_t _field_rows = 0;
  std::vector<int64_t> _starts;
  uint64_t _segment_base = 0;
  std::span<const int64_t> _row_starts;
  size_t _next_start = 0;
  duckdb::PushedFilters* _filters = nullptr;
  std::vector<std::string_view> _gathered;
  CopyRowError _error;
  uint64_t _lines = 0;
  std::exception_ptr _walk_error;
  const pg::CopyBatch* _batch = nullptr;
  uint64_t _seq = 0;
  size_t _segment = 0;
  size_t _pos = 0;
};

}  // namespace irs::pg
