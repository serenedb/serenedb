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

#include "iresearch/utils/compression/bitpacking.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class ParquetDecodeUtils {
  //===--------------------------------------------------------------------===//
  // Bitpacking
  //===--------------------------------------------------------------------===//
 private:
  static constexpr uint8_t BITPACK_DLEN = 8;
  static constexpr uint8_t BITPACK_MAX_WIDTH = 64;

  static void CheckWidth(const uint8_t width) {
    if (width > BITPACK_MAX_WIDTH) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("The width (", width,
                ") of the bitpacked data exceeds the supported max width (",
                BITPACK_MAX_WIDTH, "), the file might be corrupted."));
    }
  }

  template<typename T>
  static void CheckWidthOf(const uint8_t width) {
    CheckWidth(width);
    if (width > sizeof(T) * BITPACK_DLEN) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("The width (", width,
                ") of the bitpacked data exceeds the maximum width (",
                sizeof(T) * BITPACK_DLEN,
                ") for the target type, the file might be corrupted."));
    }
  }

  static void CheckAvailable(ByteBuffer& src,
                             const bitpacking_width_t bitpack_pos, idx_t count,
                             const bitpacking_width_t width) {
    src.available((bitpack_pos + count * width + BITPACK_DLEN - 1) /
                  BITPACK_DLEN);
  }

  static void Advance(ByteBuffer& src, bitpacking_width_t& bitpack_pos,
                      idx_t count, const bitpacking_width_t width) {
    idx_t bits = bitpack_pos + count * width;
    if (bitpack_pos == 0) {
      const idx_t remainder =
        count % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE * width;
      src.unsafe_inc((bits - remainder) / BITPACK_DLEN);
      bits = remainder;
    }
    const idx_t bytes = bits == 0 ? 0 : (bits - 1) / BITPACK_DLEN;
    src.unsafe_inc(bytes);
    bitpack_pos =
      UnsafeNumericCast<bitpacking_width_t>(bits - bytes * BITPACK_DLEN);
  }

 public:
  template<typename T>
  static void BitUnpack(ByteBuffer& src, bitpacking_width_t& bitpack_pos,
                        T* dst, idx_t count, const bitpacking_width_t width) {
    CheckWidthOf<T>(width);
    CheckAvailable(src, bitpack_pos, count, width);
    bitpacking::UnpackValues<T>(src.ptr, bitpack_pos, dst, count, width);
    Advance(src, bitpack_pos, count, width);
  }

  static void Skip(ByteBuffer& src, bitpacking_width_t& bitpack_pos,
                   idx_t count, const bitpacking_width_t width) {
    CheckWidth(width);
    CheckAvailable(src, bitpack_pos, count, width);
    Advance(src, bitpack_pos, count, width);
  }

  template<typename T>
  static void BitPackAligned(T* src, data_ptr_t dst, const idx_t count,
                             const bitpacking_width_t width) {
    D_ASSERT(width <= BITPACK_MAX_WIDTH);
    D_ASSERT(count % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE ==
             0);
    BitpackingPrimitives::PackBuffer<T, true>(dst, src, count, width);
  }

  template<typename T>
  static void BitUnpackAligned(ByteBuffer& src, T* dst, const idx_t count,
                               const bitpacking_width_t width) {
    CheckWidthOf<T>(width);
    if (count % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Aligned bitpacking count must be a multiple of ",
                BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE));
    }
    CheckAvailable(src, 0, count, width);
    BitpackingPrimitives::UnPackBuffer<T>(data_ptr_cast(dst), src.ptr, count,
                                          width);
    src.unsafe_inc(count * width / BITPACK_DLEN);
  }

  //===--------------------------------------------------------------------===//
  // Zigzag and varint, through EncodingUtil
  //===--------------------------------------------------------------------===//
 public:
  template<typename UNSIGNED>
  static
    typename std::enable_if<std::is_unsigned<UNSIGNED>::value,
                            typename std::make_signed<UNSIGNED>::type>::type
    ZigzagToInt(UNSIGNED x) {
    return EncodingUtil::ZigZagDecode(x);
  }

  template<typename SIGNED>
  static
    typename std::enable_if<std::is_signed<SIGNED>::value,
                            typename std::make_unsigned<SIGNED>::type>::type
    IntToZigzag(SIGNED x) {
    return EncodingUtil::ZigZagEncode(x);
  }

  template<typename T>
  static T VarintDecode(ByteBuffer& buf) {
    buf.available(1);
    if (!(*buf.ptr & 0x80)) {
      const T result = *buf.ptr;
      buf.unsafe_inc(1);
      return result;
    }
    T result;
    const auto size =
      EncodingUtil::TryDecodeUnsignedLEB128(buf.ptr, buf.len, result);
    if (size == 0) {
      buf.available(EncodingUtil::MaxLEB128Size<T>());
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Varint-decoding found too large number"));
    }
    buf.unsafe_inc(size);
    return result;
  }
};

}  // namespace duckdb
