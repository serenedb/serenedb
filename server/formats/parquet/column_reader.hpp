////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <stdint.h>
#include <string.h>

#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/decoder/buffered.hpp"
#include "server/formats/parquet/decoder/delta_byte_array.hpp"
#include "server/formats/parquet/decoder/delta_length_byte_array.hpp"
#include "server/formats/parquet/decoder/dictionary.hpp"
#include "server/formats/parquet/decoder/rle.hpp"
#include "server/formats/parquet/encoding/bss_decoder.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"
#include "server/formats/parquet/statistics.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

class ParquetReader;
struct TableFilterState;
class Allocator;
class ThriftFileTransport;
class Vector;

using duckdb_parquet::ColumnChunk;
using duckdb_parquet::CompressionCodec;
using duckdb_parquet::FieldRepetitionType;
using duckdb_parquet::PageHeader;
using duckdb_parquet::SchemaElement;
using duckdb_parquet::Type;

struct ColumnReaderInput {
 public:
  ColumnReaderInput(uint64_t num_values, data_ptr_t define_out,
                    data_ptr_t repeat_out)
    : num_values(num_values), define_out(define_out), repeat_out(repeat_out) {}

 public:
  uint64_t num_values;
  data_ptr_t define_out;
  data_ptr_t repeat_out;
};

class ColumnReader {
  template<typename DECODER>
  friend class BufferedDecoder;
  friend class DeltaByteArrayDecoder;
  friend class DeltaLengthByteArrayDecoder;
  friend class DictionaryDecoder;
  friend class RLEDecoder;

 public:
  ColumnReader(const ParquetReader& reader,
               const ParquetColumnSchema& schema_p);
  virtual ~ColumnReader() = default;

 public:
  static std::unique_ptr<ColumnReader> CreateReader(
    const ParquetReader& reader, const ParquetColumnSchema& schema);
  virtual void InitializeRead(idx_t row_group_index, idx_t row_group_num_rows,
                              const ArenaSpan<ColumnChunk>& columns,
                              ThriftFileTransport& transport_p);
  virtual idx_t Read(ColumnReaderInput& input, Vector& result);
  virtual void Select(ColumnReaderInput& input, Vector& result,
                      const SelectionVector& sel, idx_t approved_tuple_count);
  virtual void Filter(ColumnReaderInput& input, Vector& result,
                      const TableFilter& filter, TableFilterState& filter_state,
                      SelectionVector& sel, idx_t& approved_tuple_count,
                      bool is_first_filter);
  static void ApplyFilter(Vector& v, const TableFilter& filter,
                          TableFilterState& filter_state, idx_t scan_count,
                          SelectionVector& sel, idx_t& approved_tuple_count);
  virtual void Skip(idx_t num_values) { pending_skips += num_values; }
  virtual void KeepSelected(Vector& result, const SelectionVector& sel,
                            idx_t count, SelCache& cache) const {
    result.Slice(sel, count, cache);
  }

  const ParquetReader& Reader() { return reader; }
  const LogicalType& Type() const { return column_schema.type; }
  const ParquetColumnSchema& Schema() const { return column_schema; }
  virtual bool ReadsByteLengths() const { return false; }

  idx_t ColumnIndex() const { return column_schema.column_index; }
  idx_t MaxDefine() const { return column_schema.max_define; }
  idx_t MaxRepeat() const { return column_schema.max_repeat; }
  bool IsSkipped() const { return !chunk; }
  //! Set the parent reader (the composite reader this reader is a child of).
  //! Top-level readers have no parent.
  void SetParent(ColumnReader& parent_p) { parent = parent_p; }
  //! Whether this is a top-level reader (i.e. it has no parent reader)
  bool IsRoot() const { return !parent; }
  //! Whether every value in the current row group's column chunk is NULL
  //! (according to its statistics)
  bool AllValuesAreNull() const;

  virtual idx_t FileOffset() const;
  static idx_t ChunkOffset(const ColumnChunk& chunk);
  virtual void GatherColumnChunks(
    irs::containers::FlatHashSet<idx_t>& column_chunks) const;
  virtual idx_t GroupRowsAvailable() { return group_rows_available; }

  // register the range this reader will touch for prefetching
  virtual void RegisterPrefetch(ThriftFileTransport& transport,
                                bool allow_merge);

  virtual std::unique_ptr<BaseStatistics> Stats(
    const duckdb_parquet::RowGroup& row_group, idx_t row_group_idx);
  virtual std::unique_ptr<BaseStatistics> PageStats(
    const duckdb_parquet::Statistics& page_stats) const;
  void ValidateColumnMetadata(idx_t row_group_num_rows,
                              const ColumnChunk& column);

  template<typename VALUE_TYPE, typename CONVERSION, bool HAS_DEFINES>
  void PlainTemplatedDefines(ByteBuffer& plain_data, const uint8_t* defines,
                             uint64_t num_values, idx_t result_offset,
                             Vector& result) {
    if (CONVERSION::PlainAvailable(plain_data, num_values)) {
      PlainTemplatedInternal<VALUE_TYPE, CONVERSION, HAS_DEFINES, false>(
        plain_data, defines, num_values, result_offset, result);
    } else {
      PlainTemplatedInternal<VALUE_TYPE, CONVERSION, HAS_DEFINES, true>(
        plain_data, defines, num_values, result_offset, result);
    }
  }
  template<typename VALUE_TYPE, typename CONVERSION>
  void PlainTemplated(ByteBuffer& plain_data, const uint8_t* defines,
                      uint64_t num_values, idx_t result_offset,
                      Vector& result) {
    if (HasDefines() && defines) {
      PlainTemplatedDefines<VALUE_TYPE, CONVERSION, true>(
        plain_data, defines, num_values, result_offset, result);
    } else {
      PlainTemplatedDefines<VALUE_TYPE, CONVERSION, false>(
        plain_data, defines, num_values, result_offset, result);
    }
  }

  template<typename CONVERSION, bool HAS_DEFINES>
  void PlainSkipTemplatedDefines(ByteBuffer& plain_data, const uint8_t* defines,
                                 uint64_t num_values) {
    if (CONVERSION::PlainAvailable(plain_data, num_values)) {
      PlainSkipTemplatedInternal<CONVERSION, HAS_DEFINES, false>(
        plain_data, defines, num_values);
    } else {
      PlainSkipTemplatedInternal<CONVERSION, HAS_DEFINES, true>(
        plain_data, defines, num_values);
    }
  }
  template<typename CONVERSION>
  void PlainSkipTemplated(ByteBuffer& plain_data, const uint8_t* defines,
                          uint64_t num_values) {
    if (HasDefines() && defines) {
      PlainSkipTemplatedDefines<CONVERSION, true>(plain_data, defines,
                                                  num_values);
    } else {
      PlainSkipTemplatedDefines<CONVERSION, false>(plain_data, defines,
                                                   num_values);
    }
  }

  template<typename VALUE_TYPE, typename CONVERSION>
  void PlainSelectTemplated(ByteBuffer& plain_data, const uint8_t* defines,
                            uint64_t num_values, Vector& result,
                            const SelectionVector& sel,
                            idx_t approved_tuple_count, idx_t result_offset) {
    if (HasDefines() && defines) {
      PlainSelectTemplatedInternal<VALUE_TYPE, CONVERSION, true, true>(
        plain_data, defines, num_values, result, sel, approved_tuple_count,
        result_offset);
    } else {
      PlainSelectTemplatedInternal<VALUE_TYPE, CONVERSION, false, true>(
        plain_data, defines, num_values, result, sel, approved_tuple_count,
        result_offset);
    }
  }

  template<typename VALUE_TYPE>
  void MoveSelected(Vector& result, const SelectionVector& sel, idx_t count,
                    SelCache& cache) const {
    if (result.GetVectorType() != VectorType::FLAT_VECTOR) {
      ColumnReader::KeepSelected(result, sel, count, cache);
      return;
    }
    auto* values = FlatVector::GetDataMutable<VALUE_TYPE>(result);
    for (idx_t i = 0; i < count; i++) {
      values[i] = values[sel.get_index(i)];
    }
    if (auto& validity = FlatVector::ValidityMutable(result);
        validity.CanHaveNull()) {
      for (idx_t i = 0; i < count; i++) {
        validity.Set(i, validity.RowIsValid(sel.get_index(i)));
      }
    }
    FlatVector::SetSize(result, count_t(count));
  }

  idx_t GetValidCount(uint8_t* defines, idx_t count, idx_t offset = 0) const {
    if (!defines) {
      return count;
    }
    idx_t valid_count = 0;
    for (idx_t i = offset; i < offset + count; i++) {
      valid_count += defines[i] == MaxDefine();
    }
    return valid_count;
  }

 protected:
  virtual bool SupportsDirectFilter() const { return false; }
  virtual bool SupportsDirectSelect() const { return false; }
  virtual bool PlainFilters(const TableFilter& filter) { return false; }
  virtual void PlainFilter(std::shared_ptr<ResizeableBuffer>& plain_data,
                           uint8_t* defines, idx_t num_values, Vector& result,
                           SelectionVector& sel, idx_t& approved_tuple_count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("PlainFilter called on a column reader that does "
                            "not filter plain pages"));
  }
  void DirectFilter(ColumnReaderInput& input, Vector& result,
                    const TableFilter& filter, TableFilterState& filter_state,
                    SelectionVector& sel, idx_t& approved_tuple_count);
  void DirectSelect(ColumnReaderInput& input, Vector& result,
                    const SelectionVector& sel, idx_t approved_tuple_count);
  void ReadEncrypted(PageHeader& page_hdr);
  void ReadDataEncrypted(const data_ptr_t buffer, const uint32_t buffer_size,
                         PageType::type module);
  void Read(PageHeader& page_hdr);
  void ReadData(const data_ptr_t buffer, const uint32_t buffer_size,
                PageType::type page_type);
  //! The next [size] bytes of the file where the transport holds them in one
  //! piece, moving past them; nullptr where they have to be read into a buffer
  const_data_ptr_t BorrowData(uint32_t size);

 private:
  //! this function tries to skip a page in the below conditions:
  //! 1. a previous table filter has filtered out this page
  //! 2. page statistics can be used to skip page
  bool PageIsFilteredOut(PageHeader& page_hdr,
                         optional_ptr<const TableFilter> filter,
                         optional_ptr<TableFilterState> filter_state);
  void BeginRead(data_ptr_t define_out, data_ptr_t repeat_out);
  void FinishRead(idx_t read_count);
  idx_t ReadPageHeaders(idx_t max_read,
                        optional_ptr<const TableFilter> filter = nullptr,
                        optional_ptr<TableFilterState> filter_state = nullptr,
                        idx_t rows_to_skip = 0);
  idx_t ReadInternal(ColumnReaderInput& input, Vector& result);
  //! Prepare a read of up to "max_read" rows and read the defines/repeats.
  //! Returns whether all values are valid (i.e., not NULL)
  bool PrepareRead(idx_t read_count, data_ptr_t define_out,
                   data_ptr_t repeat_out, idx_t result_offset);
  void ReadData(idx_t read_now, data_ptr_t define_out, data_ptr_t repeat_out,
                Vector& result, idx_t result_offset);

  template<typename VALUE_TYPE, typename CONVERSION, bool HAS_DEFINES,
           bool CHECKED>
  void PlainTemplatedInternal(ByteBuffer& plain_data,
                              const uint8_t* IRS_RESTRICT defines,
                              const uint64_t num_values,
                              const idx_t result_offset, Vector& result) {
    auto result_ptr = FlatVector::GetDataMutable<VALUE_TYPE>(result);
    if (!HAS_DEFINES && !CHECKED &&
        CONVERSION::PlainConstantSize() == sizeof(VALUE_TYPE)) {
      // we can memcpy
      idx_t copy_count = num_values * CONVERSION::PlainConstantSize();
      memcpy(result_ptr + result_offset, plain_data.ptr, copy_count);
      plain_data.unsafe_inc(copy_count);
      return;
    }
    auto& result_mask = FlatVector::ValidityMutable(result);
    for (idx_t row_idx = result_offset; row_idx < result_offset + num_values;
         row_idx++) {
      if (HAS_DEFINES && defines[row_idx] != MaxDefine()) {
        result_mask.SetInvalid(row_idx);
        continue;
      }
      result_ptr[row_idx] =
        CONVERSION::template PlainRead<CHECKED>(plain_data, *this);
    }
  }

  template<typename CONVERSION, bool HAS_DEFINES, bool CHECKED>
  void PlainSkipTemplatedInternal(ByteBuffer& plain_data,
                                  const uint8_t* IRS_RESTRICT defines,
                                  const uint64_t num_values,
                                  idx_t row_offset = 0) {
    if (!HAS_DEFINES && CONVERSION::PlainConstantSize() > 0) {
      if constexpr (CHECKED) {
        plain_data.inc(num_values * CONVERSION::PlainConstantSize());
      } else {
        plain_data.unsafe_inc(num_values * CONVERSION::PlainConstantSize());
      }
      return;
    }
    for (idx_t row_idx = row_offset; row_idx < row_offset + num_values;
         row_idx++) {
      if (HAS_DEFINES && defines[row_idx] != MaxDefine()) {
        continue;
      }
      CONVERSION::template PlainSkip<CHECKED>(plain_data, *this);
    }
  }

  template<typename VALUE_TYPE, typename CONVERSION, bool HAS_DEFINES,
           bool CHECKED>
  void PlainSelectTemplatedInternal(ByteBuffer& plain_data,
                                    const uint8_t* IRS_RESTRICT defines,
                                    const uint64_t num_values, Vector& result,
                                    const SelectionVector& sel,
                                    idx_t approved_tuple_count,
                                    idx_t result_offset) {
    auto result_ptr =
      FlatVector::GetDataMutable<VALUE_TYPE>(result) + result_offset;
    auto& result_mask = FlatVector::ValidityMutable(result);
    idx_t current_entry = 0;
    for (idx_t i = 0; i < approved_tuple_count; i++) {
      auto next_entry = sel.get_index(i);
      D_ASSERT(current_entry <= next_entry);
      // perform any skips forward if required
      PlainSkipTemplatedInternal<CONVERSION, HAS_DEFINES, CHECKED>(
        plain_data, defines, next_entry - current_entry, current_entry);
      // read this row
      if (HAS_DEFINES && defines[next_entry] != MaxDefine()) {
        result_mask.SetInvalid(result_offset + next_entry);
      } else {
        result_ptr[next_entry] =
          CONVERSION::template PlainRead<CHECKED>(plain_data, *this);
      }
      current_entry = next_entry + 1;
    }
    if (current_entry < num_values) {
      // skip forward to the end of where we are selecting
      PlainSkipTemplatedInternal<CONVERSION, HAS_DEFINES, CHECKED>(
        plain_data, defines, num_values - current_entry, current_entry);
    }
  }

 protected:
  Allocator& GetAllocator();
  // readers that use the default Read() need to implement those
  virtual void PlainSkip(ByteBuffer& plain_data, uint8_t* defines,
                         idx_t num_values);
  virtual void Plain(ByteBuffer& plain_data, uint8_t* defines, idx_t num_values,
                     idx_t result_offset, Vector& result);
  virtual void Plain(std::shared_ptr<ResizeableBuffer>& plain_data,
                     uint8_t* defines, idx_t num_values, idx_t result_offset,
                     Vector& result) {
    Plain(*plain_data, defines, num_values, result_offset, result);
  }
  virtual void PlainSelect(std::shared_ptr<ResizeableBuffer>& plain_data,
                           uint8_t* defines, idx_t num_values, Vector& result,
                           const SelectionVector& sel, idx_t count,
                           idx_t result_offset);

  // applies any skips that were registered using Skip()
  virtual void ApplyPendingSkips(data_ptr_t define_out, data_ptr_t repeat_out);

  bool HasDefines() const { return MaxDefine() > 0; }

  bool HasRepeats() const { return MaxRepeat() > 0; }

  void CheckPageOffset(std::string_view page, int64_t offset) const;

 protected:
  const ParquetColumnSchema& column_schema;

  const ParquetReader& reader;
  idx_t pending_skips = 0;
  bool page_is_filtered_out = false;

  virtual void ResetPage() {}
  virtual void PlainPage(const ByteBuffer& values) {}

 private:
  void AllocateBlock(idx_t size);
  void PrepareRead(optional_ptr<const TableFilter> filter,
                   optional_ptr<TableFilterState> filter_state,
                   idx_t rows_to_skip = 0);
  void PreparePage(PageHeader& page_hdr);
  void PrepareDataPage(PageHeader& page_hdr);
  void PreparePageV2(PageHeader& page_hdr);
  void ReadUncompressed(const PageHeader& page_hdr, uint32_t body_size);
  void ReadCompressed(PageType::type page_type, uint32_t size, data_ptr_t dst,
                      idx_t dst_size);
  uint32_t PageBodySize(const PageHeader& page_hdr) const;
  uint32_t StoredPageSize(const PageHeader& page_hdr) const;
  void DecompressInternal(CompressionCodec::type codec, const_data_ptr_t src,
                          idx_t src_size, data_ptr_t dst, idx_t dst_size);
  BlockDecompressor decompressor;
  const ColumnChunk* chunk = nullptr;
  //! The composite reader this reader is a child of
  //! (struct/list/variant/expression). Null for top-level readers.
  optional_ptr<ColumnReader> parent;

  ThriftFileTransport* transport;
  idx_t page_rows_available{0};
  idx_t group_rows_available;
  idx_t chunk_read_offset;
  uint16_t page_ordinal = 0;

  struct DictionaryPage {};

  std::shared_ptr<ResizeableBuffer> block;
  std::optional<RleBpDecoder> defined_decoder;
  std::optional<RleBpDecoder> repeated_decoder;
  DictionaryDecoder dictionary_decoder;
  std::variant<std::monostate, DictionaryPage, DeltaBinaryPackedDecoder,
               RLEDecoder, DeltaLengthByteArrayDecoder, DeltaByteArrayDecoder,
               ByteStreamSplitDecoder>
    page_decoder;
  bool is_encrypted = false;
  CryptoMetaData aad_crypto_metadata;

  //! The page header views point into the prefetched bytes, or into these where
  //! they could not be read in place
  ArenaAllocator header_arena;
  ResizeableBuffer header_copy;
  AllocatedData header_plain;

  //! Resizeable buffers used for the various encodings above
  ResizeableBuffer encoding_buffers[2];

 public:
  template<typename T>
  bool AllowsDownCast() const {
    return T::TYPE == PhysicalType::INVALID || Type().InternalType() == T::TYPE;
  }
};

}  // namespace duckdb
