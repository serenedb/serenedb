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

#include <span>

#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/utils/icu/utf8_validation.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/formats/avro/binary.hpp"
#include "server/formats/avro/schema.hpp"
#include "server/formats/pushed_filters.hpp"
#include "server/formats/rows/input.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

class AvroSource : public ScanFile {
 public:
  AvroSource(ClientContext& context, const OpenFileInfo& file);

 public:
  AvroHeader header;
};

enum class AvroDecode : uint8_t {
  NULL_VALUE,
  BOOLEAN,
  INT,
  DATE,
  TIME_MILLIS,
  TIME_MICROS,
  LONG,
  TIMESTAMP_MILLIS,
  FLOAT,
  DOUBLE,
  STRING,
  UUID_STRING,
  BYTES,
  DECIMAL_BYTES_INT16,
  DECIMAL_BYTES_INT32,
  DECIMAL_BYTES_INT64,
  DECIMAL_BYTES_INT128,
  FIXED,
  UUID_FIXED,
  DECIMAL_FIXED_INT16,
  DECIMAL_FIXED_INT32,
  DECIMAL_FIXED_INT64,
  DECIMAL_FIXED_INT128,
  DURATION,
  ENUM,
  RECORD,
  EMPTY_RECORD,
  ARRAY,
  ARRAY_MAP,
  MAP,
  UNION,
  NULLABLE,
};

enum class AvroFast : uint8_t {
  NONE,
  BOOLEAN,
  INT,
  TIME_MILLIS,
  TIME_MICROS,
  LONG,
  TIMESTAMP_MILLIS,
  FLOAT,
  DOUBLE,
  STRING,
  BYTES,
};

struct AvroNode {
  static AvroNode Plan(const AvroType& type, Utf8Validation utf8_validation,
                       bool ascii);

  AvroDecode decode = AvroDecode::NULL_VALUE;
  AvroKind kind = AvroKind::NULL_TYPE;
  AvroFast fast = AvroFast::NONE;
  uint8_t null_byte = 0xFF;
  uint8_t value_byte = 0xFF;
  PhysicalType physical = PhysicalType::INVALID;
  idx_t size = 0;
  bool strings = false;
  bool ascii = false;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
  std::vector<AvroNode> children;
  std::vector<idx_t> members;
};

enum class AvroFieldRole : uint8_t {
  SKIP,
  DECODE,
  DEFER,
};

struct AvroField {
  AvroNode node;
  AvroNode ascii_node;
  AvroFieldRole role = AvroFieldRole::SKIP;
  idx_t output = DConstants::INVALID_INDEX;
  idx_t deferred = DConstants::INVALID_INDEX;
};

struct AvroTarget {
  Vector* vector = nullptr;
  data_ptr_t data = nullptr;
  ValidityMask* validity = nullptr;
};

struct AvroReaderColumn {
  idx_t file_column;
  idx_t output_column;
};

struct AvroReaderColumns {
  std::vector<AvroReaderColumn> reads;
  optional_ptr<const TableFilterSet> filters;
  idx_t file_row_number = DConstants::INVALID_INDEX;
  Utf8Validation utf8_validation = Utf8Validation::STRICT_UTF8;
};

class AvroReaderGlobal {
 public:
  AvroReaderGlobal(ClientContext& context, std::shared_ptr<AvroSource> source,
                   const AvroType& root, AvroReaderColumns columns);

  idx_t MaxThreads() const { return ranges->MaxThreads(context); }
  bool Claim(idx_t& range) { return ranges->Claim(range); }
  void Finish(idx_t range) { ranges->Finish(range); }
  idx_t FinishBlocks(idx_t range, idx_t first_block, idx_t blocks_end);
  double Progress() const { return source->Progress(); }

 public:
  ClientContext& context;
  std::shared_ptr<AvroSource> source;
  AvroReaderColumns columns;
  std::vector<AvroField> fields;
  std::unique_ptr<AvroNode> root_union;
  idx_t record_branch = 0;
  std::unique_ptr<RowRanges> ranges;
  idx_t stream_bytes = 0;
  idx_t deferred = 0;
  std::vector<bool> deferred_outputs;
  bool walk = false;
  bool ascii_blocks = false;

 private:
  absl::Mutex chain_lock;
  irs::TrackedVector<idx_t> chain_first;
  irs::TrackedVector<idx_t> chain_end;
  idx_t chain_finished = 0;
};

class AvroReader {
 public:
  explicit AvroReader(AvroReaderGlobal& global);
  void UseFilterOrder(optional_ptr<AdaptiveFilter> order) {
    pushed_filters.UseOrder(order);
  }
  bool Park(TableFunctionInput& input);
  ~AvroReader();

  bool Claim();
  bool Claimed() const { return claimed; }
  void Release() { claimed = false; }
  idx_t Scan(DataChunk& output,
             optional_ptr<TableFunctionInput> input = nullptr);
  idx_t Lookup(std::span<const int64_t> rows, std::span<idx_t> survivors,
               DataChunk& output);

 private:
  idx_t ScanBlocks(DataChunk& output, optional_ptr<TableFunctionInput> input);
  void Load(optional_ptr<TableFunctionInput> input);
  void LoadIntake(optional_ptr<TableFunctionInput> input);
  idx_t CutBlocks(idx_t begin) const;
  bool NextBlock();
  bool FindSync(idx_t& position);
  idx_t Ensure(idx_t from, idx_t to);
  idx_t KeepFrom(idx_t start) const {
    return searching ? std::min(sync_from, start) : start;
  }
  const char* At(idx_t position) const {
    return window.bytes->data + (position - window.bytes->offset);
  }
  bool ParseBlock(idx_t start, int64_t& count, idx_t& data_start, idx_t& size);
  void OpenBlock(idx_t data_start, idx_t size) {
    InstallBlock(At(data_start), size, window.bytes);
  }
  void InstallBlock(const char* data, idx_t size,
                    std::shared_ptr<RowBytes> source);
  std::shared_ptr<RowBytes> PoolBuffer();
  bool LookupBlock(RowLookup& lookup, idx_t block, idx_t& records);
  void Pin(const std::shared_ptr<RowBytes>& bytes);
  void Target(DataChunk& output, const AvroField& field);
  idx_t Fill(DataChunk& output);
  void Walk(idx_t first, idx_t count, DataChunk& output);
  bool RootBranch(const char*& pos, const char* end);
  idx_t Complete(DataChunk& output, idx_t rows);
  idx_t ApplyFilters(DataChunk& output, idx_t rows, bool lookup);
  [[noreturn]] void ThrowCorrupt(const std::string& detail) const;

 private:
  AvroReaderGlobal& global;
  const AvroHeader& header;
  RowWindow window;
  AvroDecompressor decompressor;
  PushedFilters pushed_filters;
  idx_t range = 0;
  idx_t range_end = 0;
  idx_t next_block = 0;
  idx_t sync_from = 0;
  bool claimed = false;
  bool loaded = false;
  bool searching = false;
  bool block_ascii = false;
  std::optional<RowIntake> intake;
  idx_t block_offset = 0;
  idx_t first_block = DConstants::INVALID_INDEX;
  idx_t blocks_end = DConstants::INVALID_INDEX;
  idx_t block_left = 0;
  idx_t record_index = 0;
  const char* cursor = nullptr;
  const char* block_end = nullptr;
  std::shared_ptr<RowBytes> block_bytes;
  std::unique_ptr<RowLookup> row_lookup;
  irs::TrackedVector<std::shared_ptr<RowBytes>> pins;
  irs::TrackedVector<std::shared_ptr<RowBytes>> pool;
  std::vector<AvroTarget> targets;
  irs::TrackedVector<const char*> positions;
  const char* row_ends[STANDARD_VECTOR_SIZE];
  int64_t identities[STANDARD_VECTOR_SIZE];
};

}  // namespace duckdb
