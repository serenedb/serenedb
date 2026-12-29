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

#include "iresearch/utils/bits/prefix_sum.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/parquet/decode_utils.hpp"

namespace duckdb {

class DbpDecoder {
 public:
  DbpDecoder(const data_ptr_t buffer, const uint32_t buffer_len)
    : buffer_(buffer, buffer_len),
      //<block size in values> <number of miniblocks in a block> <total value
      // count> <first value>
      block_size_in_values(ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_)),
      number_of_miniblocks_per_block(DecodeNumberOfMiniblocksPerBlock(buffer_)),
      number_of_values_in_a_miniblock(block_size_in_values /
                                      number_of_miniblocks_per_block),
      total_value_count(ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_)),
      previous_value(ParquetDecodeUtils::ZigzagToInt(
        ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_))),
      // init state to something sane
      is_first_value(true),
      read_values(0),
      min_delta(std::numeric_limits<int64_t>::max()),
      miniblock_index(number_of_miniblocks_per_block - 1),
      list_of_bitwidths_of_miniblocks(nullptr),
      miniblock_offset(number_of_values_in_a_miniblock) {
    if (!(block_size_in_values % number_of_miniblocks_per_block == 0 &&
          number_of_values_in_a_miniblock %
              BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE ==
            0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG(
          "Parquet file has invalid block sizes for DELTA_BINARY_PACKED"));
    }
  }

  ByteBuffer BufferPtr() const { return buffer_; }

  uint64_t TotalValues() const { return total_value_count; }

  template<typename T>
  void GetBatch(const data_ptr_t target_values_ptr, const idx_t batch_size) {
    if (read_values + batch_size > total_value_count) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("DBP decode did not find enough values"));
    }
    read_values += batch_size;
    GetBatchInternal<T>(target_values_ptr, batch_size);
  }

  template<typename T>
  void Skip(idx_t skip_count) {
    if (read_values + skip_count > total_value_count) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("DBP decode did not find enough values"));
    }
    read_values += skip_count;
    GetBatchInternal<T, true>(nullptr, skip_count);
  }

  void Finalize() {
    if (miniblock_offset == number_of_values_in_a_miniblock) {
      return;
    }
    bitpacking_width_t bitpack_pos = 0;
    ParquetDecodeUtils::Skip(buffer_, bitpack_pos,
                             number_of_values_in_a_miniblock - miniblock_offset,
                             list_of_bitwidths_of_miniblocks[miniblock_index]);
    miniblock_offset = number_of_values_in_a_miniblock;
  }

 private:
  static idx_t DecodeNumberOfMiniblocksPerBlock(ByteBuffer& buffer) {
    auto res = ParquetDecodeUtils::VarintDecode<uint64_t>(buffer);
    if (res == 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Parquet file has invalid number of miniblocks "
                              "per block for DELTA_BINARY_PACKED"));
    }
    return res;
  }

  template<typename T, bool SKIP_READ = false>
  void GetBatchInternal(const data_ptr_t target_values_ptr,
                        const idx_t batch_size) {
    if (batch_size == 0) {
      return;
    }
    D_ASSERT(target_values_ptr || SKIP_READ);

    T* target_values = nullptr;
    if (!SKIP_READ) {
      target_values = reinterpret_cast<T*>(target_values_ptr);
    }
    idx_t target_values_offset = 0;
    if (is_first_value) {
      if (!SKIP_READ) {
        target_values[0] = static_cast<T>(previous_value);
      }
      target_values_offset++;
      is_first_value = false;
    }

    while (target_values_offset < batch_size) {
      // Copy over any remaining data
      const idx_t next = std::min(batch_size - target_values_offset,
                                  unpacked_count - unpacked_offset);
      if (next != 0) {
        Accumulate<T, SKIP_READ>(
          SKIP_READ ? nullptr : target_values + target_values_offset, next);
        target_values_offset += next;
        continue;
      }

      // Move to next miniblock / block
      D_ASSERT(unpacked_offset == unpacked_count);
      D_ASSERT(miniblock_index < number_of_miniblocks_per_block);
      D_ASSERT(miniblock_offset <= number_of_values_in_a_miniblock);
      if (miniblock_offset == number_of_values_in_a_miniblock) {
        miniblock_offset = 0;
        if (++miniblock_index == number_of_miniblocks_per_block) {
          // <min delta> <list of bitwidths of miniblocks> <miniblocks>
          min_delta = ParquetDecodeUtils::ZigzagToInt(
            ParquetDecodeUtils::VarintDecode<uint64_t>(buffer_));
          buffer_.available(number_of_miniblocks_per_block);
          list_of_bitwidths_of_miniblocks = buffer_.ptr;
          buffer_.unsafe_inc(number_of_miniblocks_per_block);
          miniblock_index = 0;
        }
      }

      // Unpack from current miniblock
      const auto width = list_of_bitwidths_of_miniblocks[miniblock_index];
      unpacked_count = std::min(
        number_of_values_in_a_miniblock - miniblock_offset, UNPACK_BATCH_SIZE);
      unpacked_offset = 0;
      unpacked_wide = width > sizeof(uint32_t) * 8;
      if (unpacked_wide) {
        ParquetDecodeUtils::BitUnpackAligned(
          buffer_, reinterpret_cast<uint64_t*>(unpacked_data), unpacked_count,
          width);
      } else {
        ParquetDecodeUtils::BitUnpackAligned(
          buffer_, reinterpret_cast<uint32_t*>(unpacked_data), unpacked_count,
          width);
      }
      miniblock_offset += unpacked_count;
    }
  }

  template<typename T, bool SKIP_READ>
  void Accumulate(T* target, idx_t count) {
    using U = typename std::make_unsigned<T>::type;
    auto* to = reinterpret_cast<U*>(target);
    const auto delta = static_cast<U>(min_delta);
    auto sum = static_cast<U>(previous_value);
    if (unpacked_wide) {
      const auto* from = unpacked_data + unpacked_offset * sizeof(uint64_t);
      sum =
        irs::PrefixSum<U, uint64_t, !SKIP_READ>(from, count, sum, delta, to);
    } else {
      const auto* from = unpacked_data + unpacked_offset * sizeof(uint32_t);
      sum =
        irs::PrefixSum<U, uint32_t, !SKIP_READ>(from, count, sum, delta, to);
    }
    previous_value = static_cast<int64_t>(static_cast<T>(sum));
    unpacked_offset += count;
  }

 private:
  static constexpr idx_t UNPACK_BATCH_SIZE =
    8 * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;

  ByteBuffer buffer_;
  const idx_t block_size_in_values;
  const idx_t number_of_miniblocks_per_block;
  const idx_t number_of_values_in_a_miniblock;
  const idx_t total_value_count;
  int64_t previous_value;

  bool is_first_value;
  bool unpacked_wide = false;
  idx_t read_values;

  //! Block stuff
  int64_t min_delta;
  idx_t miniblock_index;
  bitpacking_width_t* list_of_bitwidths_of_miniblocks;
  idx_t miniblock_offset;
  alignas(uint64_t) data_t unpacked_data[UNPACK_BATCH_SIZE * sizeof(uint64_t)];
  idx_t unpacked_count = 0;
  idx_t unpacked_offset = 0;
};

}  // namespace duckdb
