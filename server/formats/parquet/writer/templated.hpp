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

#include <absl/functional/overload.h>

#include <algorithm>
#include <array>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <type_traits>
#include <utility>
#include <variant>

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
#include "server/formats/parquet/writer/valid_batches.hpp"

namespace duckdb {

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
  idx_t next_dictionary_index = 0;
  duckdb_parquet::Encoding::type encoding{duckdb_parquet::Encoding::PLAIN};
};

template<typename TGT>
using ParquetValueEncoder = std::conditional_t<
  std::is_integral_v<TGT>, DbpEncoder,
  std::conditional_t<std::is_same_v<TGT, string_t>, DlbaEncoder, BssEncoder>>;

template<typename SRC, typename TGT, typename OP>
class StandardWriterPageState : public ColumnWriterPageState {
 public:
  explicit StandardWriterPageState(
    StandardColumnWriterState<SRC, TGT, OP>& column)
    : column(column) {}

  StandardColumnWriterState<SRC, TGT, OP>& column;
  std::variant<std::monostate, RleBpEncoder, ParquetValueEncoder<TGT>> encoder;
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

  static constexpr bool KEEPS_VALUES =
    std::is_same_v<SRC, TGT> &&
    (std::is_same_v<OP, ParquetCastOperator> || std::is_same_v<TGT, string_t>);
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
    using Encoding = duckdb_parquet::Encoding;
    auto& state = downCast<StandardColumnWriterState<SRC, TGT, OP>>(state_p);
    const auto& page_info = state_p.page_info[page_idx];
    const auto value_count =
      page_info.row_count - (page_info.empty_count + page_info.null_count);
    auto result =
      std::make_unique<StandardWriterPageState<SRC, TGT, OP>>(state);
    auto& encoder = result->encoder;
    switch (state.encoding) {
      case Encoding::PLAIN_DICTIONARY:
      case Encoding::RLE_DICTIONARY:
        D_ASSERT(state.key_bit_width != 0);
        encoder.template emplace<RleBpEncoder>(state.key_bit_width, true);
        return result;
      case Encoding::DELTA_BINARY_PACKED:
        if constexpr (std::is_integral_v<TGT>) {
          encoder.template emplace<DbpEncoder>(value_count);
          return result;
        }
        break;
      case Encoding::DELTA_LENGTH_BYTE_ARRAY:
        if constexpr (std::is_same_v<TGT, string_t>) {
          encoder.template emplace<DlbaEncoder>(
            BufferAllocator::Get(writer.GetContext()), value_count,
            page_info.estimated_page_size);
          return result;
        }
        break;
      case Encoding::BYTE_STREAM_SPLIT:
        if constexpr (std::is_floating_point_v<TGT>) {
          encoder.template emplace<BssEncoder>(
            BufferAllocator::Get(writer.GetContext()), value_count,
            sizeof(TGT));
          return result;
        }
        break;
      case Encoding::PLAIN:
        return result;
      default:
        break;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Encoding ", magic_enum::enum_name(state.encoding),
                            " is not one of this column's"));
  }

  void FlushPageState(WriteStream& temp_writer,
                      ColumnWriterPageState* state_p) override {
    downCast<StandardWriterPageState<SRC, TGT, OP>>(*state_p).encoder.visit(
      absl::Overload{[](std::monostate) {},
                     [&](auto& encoder) { encoder.Finish(temp_writer); }});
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

    ForEachValidBatch(validity, data_ptr, 0, count, insert);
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
    auto& page_state =
      downCast<StandardWriterPageState<SRC, TGT, OP>>(*page_state_p);
    const auto& mask = FlatVector::Validity(input_column);
    const auto* const data = FlatVector::GetData<SRC>(input_column);
    const auto for_each_target = [&](auto&& write) {
      if constexpr (OP::STATS_OF_SOURCE) {
        ForEachValidBatch(mask, data, chunk_start, chunk_end,
                          [&](std::span<const SRC> values) {
                            OP::template HandleStats<SRC, TGT>(stats, values);
                            ForEachBatch<TGT>(
                              values,
                              [](const SRC& value) {
                                return OP::template Operation<SRC, TGT>(value);
                              },
                              write);
                          });
      } else {
        const auto sink = [&](std::span<const TGT> values) {
          OP::template HandleStats<SRC, TGT>(stats, values);
          write(values);
        };
        if constexpr (KEEPS_VALUES) {
          ForEachValidBatch(mask, data, chunk_start, chunk_end, sink);
        } else {
          ForEachValidBatch<TGT>(
            mask, chunk_start, chunk_end,
            [&](idx_t row) {
              return OP::template Operation<SRC, TGT>(data[row]);
            },
            sink);
        }
      }
    };
    page_state.encoder.visit(absl::Overload{
      [&](std::monostate) {
        for_each_target([&](std::span<const TGT> values) {
          if constexpr (std::is_same_v<TGT, string_t>) {
            for (const auto& value : values) {
              OP::template WriteToStream<SRC, TGT>(value, temp_writer);
            }
          } else {
            temp_writer.WriteData(const_data_ptr_cast(values.data()),
                                  values.size_bytes());
          }
        });
      },
      [&](RleBpEncoder& encoder) {
        if constexpr (STATS_PER_OCCURRENCE) {
          for_each_target([](std::span<const TGT>) {});
        }
        auto& column = page_state.column;
        const auto kept =
          std::span<const uint32_t>{column.dictionary_indices}.subspan(
            column.next_dictionary_index);
        const auto count = mask.CountValid(chunk_start, chunk_end);
        if (count <= kept.size()) {
          encoder.Write(temp_writer, kept.first(count));
          column.next_dictionary_index += count;
          return;
        }
        encoder.Write(temp_writer, kept);
        column.next_dictionary_index += kept.size();
        auto row = chunk_start;
        for (auto skipped = kept.size(); skipped != 0; row++) {
          skipped -= mask.RowIsValid(row);
        }
        std::array<uint32_t, STANDARD_VECTOR_SIZE> indices;
        idx_t found = 0;
        const auto flush = [&] {
          encoder.Write(temp_writer, std::span<const uint32_t>{indices}.first(
                                       std::exchange(found, 0)));
        };
        ForEachValidBatch(
          mask, data, row, chunk_end, [&](std::span<const SRC> values) {
            column.dictionary.GetIndices(values, [&](uint32_t index) {
              indices[found++] = index;
              if (found == indices.size()) {
                flush();
              }
            });
          });
        flush();
      },
      [&](ParquetValueEncoder<TGT>& encoder) {
        for_each_target([&](std::span<const TGT> values) {
          encoder.Write(temp_writer, values);
        });
      },
    });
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
        if constexpr (OP::STATS_OF_SOURCE) {
          OP::template HandleStats<SRC, TGT>(stats, std::span{&src_value, 1});
        } else {
          OP::template HandleStats<SRC, TGT>(stats, std::span{&tgt_value, 1});
        }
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
};

}  // namespace duckdb
