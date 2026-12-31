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

#include <algorithm>
#include <array>
#include <span>

#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/containers/primitive_dictionary.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/formats/parquet/encoding/bss_encoder.hpp"
#include "server/formats/parquet/encoding/dbp_encoder.hpp"
#include "server/formats/parquet/encoding/dlba_encoder.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "server/formats/parquet/encoding/rle_bp_encoder.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/operators.hpp"
#include "server/formats/parquet/writer/primitive.hpp"

namespace duckdb {

template<typename SRC, typename TGT, typename OP = ParquetCastOperator,
         bool ALL_VALID>
static void TemplatedWritePlain(Vector& col, ColumnWriterStatistics* stats,
                                const idx_t chunk_start, const idx_t chunk_end,
                                const ValidityMask& mask, WriteStream& ser) {
  static constexpr bool COPY_DIRECTLY_FROM_VECTOR =
    ALL_VALID && std::is_same_v<SRC, TGT> && std::is_arithmetic_v<TGT> &&
    std::is_same_v<OP, ParquetCastOperator>;

  const auto* const ptr = FlatVector::GetData<SRC>(col);

  TGT local_write[STANDARD_VECTOR_SIZE];
  idx_t local_write_count = 0;

  for (idx_t r = chunk_start; r < chunk_end; r++) {
    if (!ALL_VALID && !mask.RowIsValid(r)) {
      continue;
    }

    TGT target_value = OP::template Operation<SRC, TGT>(ptr[r]);
    OP::template HandleStats<SRC, TGT>(stats, target_value);

    if constexpr (COPY_DIRECTLY_FROM_VECTOR) {
      continue;
    } else if constexpr (std::is_arithmetic_v<TGT>) {
      local_write[local_write_count++] = target_value;
      if (local_write_count == STANDARD_VECTOR_SIZE) {
        ser.WriteData(data_ptr_cast(local_write),
                      local_write_count * sizeof(TGT));
        local_write_count = 0;
      }
    } else {
      OP::template WriteToStream<SRC, TGT>(target_value, ser);
    }
  }

  if constexpr (COPY_DIRECTLY_FROM_VECTOR) {
    ser.WriteData(const_data_ptr_cast(&ptr[chunk_start]),
                  (chunk_end - chunk_start) * sizeof(TGT));
    return;
  } else if constexpr (std::is_arithmetic_v<TGT>) {
    ser.WriteData(data_ptr_cast(local_write), local_write_count * sizeof(TGT));
  }
  // Else we already wrote to stream
}

template<typename SRC, typename TGT, typename OP>
class StandardColumnWriterState : public PrimitiveColumnWriterState {
 public:
  StandardColumnWriterState(ParquetWriter& writer,
                            duckdb_parquet::RowGroup& row_group, idx_t col_idx)
    : PrimitiveColumnWriterState(writer, row_group, col_idx),
      dictionary(BufferAllocator::Get(writer.GetContext()),
                 writer.DictionarySizeLimit().IsValid()
                   ? writer.DictionarySizeLimit().GetIndex()
                   : NumericCast<idx_t>(row_group.num_rows) / 5,
                 writer.StringDictionaryPageSizeLimit()) {}
  ~StandardColumnWriterState() override = default;

  uint32_t key_bit_width = 0;

  PrimitiveDictionary<SRC, TGT, OP> dictionary;
  irs::ScratchVector<uint32_t> dictionary_indices;
  duckdb_parquet::Encoding::type encoding{duckdb_parquet::Encoding::PLAIN};
};

template<typename SRC, typename TGT, typename OP>
class StandardWriterPageState : public ColumnWriterPageState {
 public:
  explicit StandardWriterPageState(
    const idx_t total_value_count, const idx_t estimated_page_size,
    duckdb_parquet::Encoding::type encoding_p,
    const PrimitiveDictionary<SRC, TGT, OP>& dictionary_p,
    std::span<const uint32_t> dictionary_indices_p)
    : encoding(encoding_p),
      dbp_encoder(total_value_count),
      dlba_encoder(total_value_count, estimated_page_size),
      bss_encoder(total_value_count, sizeof(TGT)),
      dictionary(dictionary_p),
      dictionary_indices(dictionary_indices_p),
      dict_bit_width(
        RleBpDecoder::ComputeBitWidthFromValueCount(dictionary.GetSize())),
      dict_encoder(dict_bit_width) {}
  duckdb_parquet::Encoding::type encoding;

  bool started{false};

  DbpEncoder dbp_encoder;
  DlbaEncoder dlba_encoder;
  BssEncoder bss_encoder;

  const PrimitiveDictionary<SRC, TGT, OP>& dictionary;
  std::span<const uint32_t> dictionary_indices;
  uint32_t dict_bit_width;
  RleBpEncoder dict_encoder;
};

template<typename SRC, typename TGT, typename OP = ParquetCastOperator>
class StandardColumnWriter : public PrimitiveColumnWriter {
 public:
  StandardColumnWriter(ParquetWriter& writer,
                       ParquetColumnSchema&& column_schema,
                       std::vector<Identifier> schema_path_p)
    : PrimitiveColumnWriter(writer, std::move(column_schema),
                            std::move(schema_path_p)) {}
  ~StandardColumnWriter() override = default;

  //! Dictionary encoding normally updates the statistics once per distinct
  //! dictionary value. Floating point statistics include nan_count, which
  //! counts every NaN value written, so they are updated per row.
  static constexpr bool STATS_PER_OCCURRENCE =
    std::is_same_v<OP, FloatingPointOperator>;

  static constexpr size_t KEPT_INDICES_PER_ROW = 8;

 public:
  std::unique_ptr<ColumnWriterState> InitializeWriteState(
    duckdb_parquet::RowGroup& row_group) override {
    auto result = std::make_unique<StandardColumnWriterState<SRC, TGT, OP>>(
      writer, row_group, row_group.columns.size());
    result->encoding = writer.GetParquetVersion() == ParquetVersion::V1
                         ? duckdb_parquet::Encoding::PLAIN_DICTIONARY
                         : duckdb_parquet::Encoding::RLE_DICTIONARY;
    RegisterToRowGroup(row_group);
    return std::move(result);
  }

  std::unique_ptr<ColumnWriterPageState> InitializePageState(
    PrimitiveColumnWriterState& state_p, idx_t page_idx) override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    const auto& page_info = state_p.page_info[page_idx];
    std::span<const uint32_t> dictionary_indices{state.dictionary_indices};
    if (!dictionary_indices.empty()) {
      idx_t first_value = 0;
      for (idx_t i = 0; i < page_idx; i++) {
        const auto& previous = state_p.page_info[i];
        first_value +=
          previous.row_count - (previous.empty_count + previous.null_count);
      }
      dictionary_indices = dictionary_indices.subspan(
        std::min<size_t>(first_value, dictionary_indices.size()));
    }
    // The prepared page size bounds the string payload for
    // DELTA_LENGTH_BYTE_ARRAY.
    auto result = std::make_unique<StandardWriterPageState<SRC, TGT, OP>>(
      page_info.row_count - (page_info.empty_count + page_info.null_count),
      page_info.estimated_page_size, state.encoding, state.dictionary,
      dictionary_indices);
    return std::move(result);
  }

  void FlushPageState(WriteStream& temp_writer,
                      ColumnWriterPageState* state_p) override {
    auto& page_state =
      downCast<StandardWriterPageState<SRC, TGT, OP>>(*state_p);
    const bool started = std::exchange(page_state.started, true);
    switch (page_state.encoding) {
      case duckdb_parquet::Encoding::DELTA_BINARY_PACKED:
        if (!started) {
          page_state.dbp_encoder.BeginWrite(temp_writer, 0);
        }
        page_state.dbp_encoder.FinishWrite(temp_writer);
        break;
      case duckdb_parquet::Encoding::PLAIN_DICTIONARY:
        // PLAIN_DICTIONARY can be treated the same as RLE_DICTIONARY
      case duckdb_parquet::Encoding::RLE_DICTIONARY:
        D_ASSERT(page_state.dict_bit_width != 0);
        if (!started) {
          temp_writer.Write<uint8_t>(page_state.dict_bit_width);
        }
        page_state.dict_encoder.FinishWrite(temp_writer);
        break;
      case duckdb_parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY:
        if (!started) {
          page_state.dlba_encoder.BeginWrite(
            BufferAllocator::Get(writer.GetContext()), temp_writer,
            string_t(""));
        }
        page_state.dlba_encoder.FinishWrite(temp_writer);
        break;
      case duckdb_parquet::Encoding::BYTE_STREAM_SPLIT:
        if (!started) {
          page_state.bss_encoder.BeginWrite(
            BufferAllocator::Get(writer.GetContext()));
        }
        page_state.bss_encoder.FinishWrite(temp_writer);
        break;
      case duckdb_parquet::Encoding::PLAIN:
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unknown encoding"));
    }
  }

  duckdb_parquet::Encoding::type GetEncoding(
    PrimitiveColumnWriterState& state_p) override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    return state.encoding;
  }

  bool HasAnalyze() override { return true; }

  void Analyze(ColumnWriterState& state_p, ColumnWriterState* parent,
               Vector& vector, idx_t count) override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    if (state.dictionary.IsFull()) {
      return;
    }

    const auto* data_ptr = FlatVector::GetData<SRC>(vector);
    const auto& validity = FlatVector::Validity(vector);
    auto& indices = state.dictionary_indices;
    const auto num_rows = NumericCast<size_t>(state.row_group.num_rows);
    indices.reserve(num_rows);
    const auto insert = [&](std::span<const SRC> values) {
      const auto first_index = indices.size();
      const auto kept =
        std::min(values.size(), num_rows * KEPT_INDICES_PER_ROW - first_index);
      indices.resize(first_index + kept);
      state.dictionary.template Insert<true>(
        values.first(kept), [next = indices.data() + first_index](
                              uint32_t index) mutable { *next++ = index; });
      state.dictionary.template Insert<true>(values.subspan(kept),
                                             [](uint32_t) {});
    };

    ForValidValues(data_ptr, validity, 0, count, insert);
  }

  void FinalizeAnalyze(ColumnWriterState& state_p) override {
    const auto type = writer.GetType(SchemaIndex());

    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    if (state.dictionary.GetSize() == 0 || state.dictionary.IsFull()) {
      state.dictionary.Reset();
      irs::containers::FreeMemory(state.dictionary_indices);
      if (writer.GetParquetVersion() == ParquetVersion::V1) {
        // Can't do the cool stuff for V1
        state.encoding = duckdb_parquet::Encoding::PLAIN;
      } else {
        // If we aren't doing dictionary encoding, these encodings are virtually
        // always better than PLAIN
        switch (type) {
          case duckdb_parquet::Type::type::INT32:
          case duckdb_parquet::Type::type::INT64:
            state.encoding = duckdb_parquet::Encoding::DELTA_BINARY_PACKED;
            break;
          case duckdb_parquet::Type::type::BYTE_ARRAY:
            state.encoding = duckdb_parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY;
            break;
          case duckdb_parquet::Type::type::FLOAT:
          case duckdb_parquet::Type::type::DOUBLE:
            state.encoding = duckdb_parquet::Encoding::BYTE_STREAM_SPLIT;
            break;
          default:
            state.encoding = duckdb_parquet::Encoding::PLAIN;
        }
      }
    } else {
      state.key_bit_width =
        RleBpDecoder::ComputeBitWidthFromValueCount(state.dictionary.GetSize());
    }
  }

  std::unique_ptr<ColumnWriterStatistics> InitializeStatsState() override {
    return OP::template InitializeStats<SRC, TGT>();
  }

  bool HasDictionary(PrimitiveColumnWriterState& state_p) override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    return state.encoding == duckdb_parquet::Encoding::RLE_DICTIONARY ||
           state.encoding == duckdb_parquet::Encoding::PLAIN_DICTIONARY;
  }

  idx_t DictionarySize(PrimitiveColumnWriterState& state_p) override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    return state.dictionary.GetSize();
  }

  void WriteVector(WriteStream& temp_writer, ColumnWriterStatistics* stats,
                   ColumnWriterPageState* page_state_p, Vector& input_column,
                   idx_t chunk_start, idx_t chunk_end) override {
    const auto& mask = FlatVector::Validity(input_column);
    if (mask.CannotHaveNull()) {
      WriteVectorInternal<true>(temp_writer, stats, page_state_p, input_column,
                                chunk_start, chunk_end);
    } else {
      WriteVectorInternal<false>(temp_writer, stats, page_state_p, input_column,
                                 chunk_start, chunk_end);
    }
  }

  void FlushDictionary(PrimitiveColumnWriterState& state_p,
                       ColumnWriterStatistics* stats) override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    D_ASSERT(state.encoding == duckdb_parquet::Encoding::RLE_DICTIONARY ||
             state.encoding == duckdb_parquet::Encoding::PLAIN_DICTIONARY);

    if (writer.EnableBloomFilters()) {
      auto bloom_filter_entries =
        state.dictionary.GetSize() *
        OP::template BloomFilterEntriesPerValue<SRC, TGT>();
      state.bloom_filter = std::make_unique<ParquetBloomFilter>(
        bloom_filter_entries, writer.BloomFilterFalsePositiveRatio());
    }

    state.dictionary.IterateValues([&](const SRC& src_value,
                                       const TGT& tgt_value) {
      if constexpr (!STATS_PER_OCCURRENCE) {
        // update the statistics
        OP::template HandleStats<SRC, TGT>(stats, tgt_value);
      }
      if (state.bloom_filter) {
        // update the bloom filter
        auto hash = OP::template XXHash64<SRC, TGT>(tgt_value);
        state.bloom_filter->FilterInsert(hash);
        auto extra_hash =
          OP::template GetExtraBloomFilterHash<SRC, TGT>(src_value, tgt_value);
        if (extra_hash) {
          state.bloom_filter->FilterInsert(*extra_hash);
        }
      }
    });

    // flush the dictionary page and add it to the to-be-written pages
    auto dictionary_size = state.dictionary.GetSize();
    WriteDictionary(state, state.dictionary.TakeTargetData(), dictionary_size);
    state.dictionary.Reset();
    irs::containers::FreeMemory(state.dictionary_indices);
    // bloom filter will be queued for writing in
    // ParquetWriter::BufferBloomFilter one level up
  }

  idx_t GetRowSize(const Vector& vector, const idx_t index,
                   const PrimitiveColumnWriterState& state_p) const override {
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    if (state.encoding == duckdb_parquet::Encoding::RLE_DICTIONARY ||
        state.encoding == duckdb_parquet::Encoding::PLAIN_DICTIONARY) {
      return (state.key_bit_width + 7) / 8;
    } else {
      return OP::template GetRowSize<SRC, TGT>(vector, index);
    }
  }

 private:
  template<bool ALL_VALID, typename BEGIN, typename WRITE>
  static void WriteTargets(ColumnWriterStatistics* stats, const SRC* data,
                           const ValidityMask& mask, idx_t row, idx_t end,
                           bool& started, BEGIN&& begin, WRITE&& write) {
    const auto target = [&](idx_t at) {
      const TGT value = OP::template Operation<SRC, TGT>(data[at]);
      OP::template HandleStats<SRC, TGT>(stats, value);
      return value;
    };
    if (!started) {
      while (row < end && !mask.RowIsValid(row)) {
        row++;
      }
      if (row == end) {
        return;
      }
      begin(target(row++));
      started = true;
    }
    for (; row < end; row++) {
      if (ALL_VALID || mask.RowIsValid(row)) {
        write(target(row));
      }
    }
  }

  template<typename F>
  static void ForValidValues(const SRC* values, const ValidityMask& validity,
                             idx_t begin, idx_t end, F&& f) {
    if (validity.CannotHaveNull()) {
      f(std::span<const SRC>{values + begin, end - begin});
      return;
    }
    std::array<SRC, 128> valid_values;
    idx_t valid_count = 0;
    for (idx_t i = begin; i < end; i++) {
      if (validity.RowIsValid(i)) {
        valid_values[valid_count++] = values[i];
        if (valid_count == valid_values.size()) {
          f(std::span<const SRC>{valid_values});
          valid_count = 0;
        }
      }
    }
    f(std::span<const SRC>{valid_values.data(), valid_count});
  }

  template<bool ALL_VALID>
  void WriteVectorInternal(WriteStream& temp_writer,
                           ColumnWriterStatistics* stats,
                           ColumnWriterPageState* page_state_p,
                           Vector& input_column, idx_t chunk_start,
                           idx_t chunk_end) {
    auto& page_state =
      downCast<StandardWriterPageState<SRC, TGT, OP>>(*page_state_p);

    const auto& mask = FlatVector::Validity(input_column);
    const auto* data_ptr = FlatVector::GetData<SRC>(input_column);

    switch (page_state.encoding) {
      case duckdb_parquet::Encoding::PLAIN_DICTIONARY:
        // PLAIN_DICTIONARY can be treated the same as RLE_DICTIONARY
      case duckdb_parquet::Encoding::RLE_DICTIONARY: {
        if (!std::exchange(page_state.started, true)) {
          temp_writer.Write<uint8_t>(page_state.dict_bit_width);
        }
        if constexpr (STATS_PER_OCCURRENCE) {
          for (idx_t row = chunk_start; row < chunk_end; row++) {
            if (ALL_VALID || mask.RowIsValid(row)) {
              OP::template HandleStats<SRC, TGT>(
                stats, OP::template Operation<SRC, TGT>(data_ptr[row]));
            }
          }
        }
        const auto write = [&](uint32_t value_index) {
          page_state.dict_encoder.WriteValue(temp_writer, value_index);
        };
        auto row = chunk_start;
        auto kept = page_state.dictionary_indices;
        for (; row < chunk_end && !kept.empty(); row++) {
          if (ALL_VALID || mask.RowIsValid(row)) {
            D_ASSERT(kept.front() ==
                     page_state.dictionary.GetIndex(data_ptr[row]));
            write(kept.front());
            kept = kept.subspan(1);
          }
        }
        page_state.dictionary_indices = kept;
        ForValidValues(data_ptr, mask, row, chunk_end,
                       [&](std::span<const SRC> values) {
                         page_state.dictionary.GetIndices(values, write);
                       });
        return;
      }
      case duckdb_parquet::Encoding::DELTA_BINARY_PACKED:
        if constexpr (std::is_integral_v<TGT>) {
          auto& encoder = page_state.dbp_encoder;
          WriteTargets<ALL_VALID>(
            stats, data_ptr, mask, chunk_start, chunk_end, page_state.started,
            [&](TGT value) { encoder.BeginWrite(temp_writer, value); },
            [&](TGT value) { encoder.WriteValue(temp_writer, value); });
          return;
        }
        break;
      case duckdb_parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY:
        if constexpr (std::is_same_v<TGT, string_t>) {
          auto& encoder = page_state.dlba_encoder;
          WriteTargets<ALL_VALID>(
            stats, data_ptr, mask, chunk_start, chunk_end, page_state.started,
            [&](const string_t& value) {
              encoder.BeginWrite(BufferAllocator::Get(writer.GetContext()),
                                 temp_writer, value);
            },
            [&](const string_t& value) {
              encoder.WriteValue(temp_writer, value);
            });
          return;
        }
        break;
      case duckdb_parquet::Encoding::BYTE_STREAM_SPLIT:
        if (!std::exchange(page_state.started, true)) {
          page_state.bss_encoder.BeginWrite(
            BufferAllocator::Get(writer.GetContext()));
        }
        TemplatedWritePlain<SRC, TGT, OP, ALL_VALID>(
          input_column, stats, chunk_start, chunk_end, mask,
          page_state.bss_encoder);
        return;
      case duckdb_parquet::Encoding::PLAIN:
        TemplatedWritePlain<SRC, TGT, OP, ALL_VALID>(
          input_column, stats, chunk_start, chunk_end, mask, temp_writer);
        return;
      default:
        break;
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Encoding ", magic_enum::enum_name(page_state.encoding),
              " is not one of this column's"));
  }
};

}  // namespace duckdb
