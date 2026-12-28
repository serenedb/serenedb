////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <array>
#include <cstring>

#include "iresearch/common/swar.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/vector/string_vector.hpp"

namespace duckdb {

//! Word at a time primitives specific to encoding string and blob payloads, on
//! top of SwarWord
struct SortKeyWord {
  static constexpr data_t STRING_DELIMITER = 0;
  static constexpr data_t BLOB_ESCAPE_CHARACTER = 1;

  //! Flags every byte of `word` that has to be escaped (\x00 or \x01)
  static inline uint64_t EscapedBytes(uint64_t word) {
    // clearing the lowest bit maps both \x00 and \x01 - and nothing else - onto
    // \x00
    return SwarWord::ZeroBytes(word & ~SwarWord::LSB);
  }

  //! Adds one to every byte of `word`, wrapping around within each byte
  static inline uint64_t IncrementBytes(uint64_t word) {
    return ((word & SwarWord::LOW7) + SwarWord::LSB) ^ (word & SwarWord::MSB);
  }

  template<bool FLIP_BYTES>
  static inline data_t FlipByte(data_t byte) {
    return FLIP_BYTES ? static_cast<data_t>(~byte) : byte;
  }

  template<bool FLIP_BYTES>
  static inline uint64_t FlipWord(uint64_t word) {
    return FLIP_BYTES ? ~word : word;
  }
};

struct SortKeyVarcharOperator {
  using TYPE = string_t;

  static constexpr bool MAY_LOSE_BITS = false;

  static idx_t GetEncodeLength(TYPE input) { return input.GetSize() + 1; }

  //! Strings are encoded by incrementing every byte, so that no byte collides
  //! with the delimiter. That is a pure per-byte mapping, so we can apply it
  //! word-at-a-time.
  template<bool FLIP_BYTES>
  static idx_t Encode(data_ptr_t result, TYPE input) {
    auto input_data = const_data_ptr_cast(input.GetDataUnsafe());
    auto input_size = input.GetSize();
    idx_t pos = 0;
    for (; pos + SwarWord::SIZE <= input_size; pos += SwarWord::SIZE) {
      auto encoded =
        SortKeyWord::IncrementBytes(Load<uint64_t>(input_data + pos));
      Store<uint64_t>(SortKeyWord::FlipWord<FLIP_BYTES>(encoded), result + pos);
    }
    for (; pos < input_size; pos++) {
      result[pos] = SortKeyWord::FlipByte<FLIP_BYTES>(
        static_cast<data_t>(input_data[pos] + 1));
    }
    result[input_size] =
      SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::STRING_DELIMITER);
    return input_size + 1;
  }

  template<bool FLIP_BYTES>
  static idx_t Decode(const_data_ptr_t input, idx_t input_size, Vector& result,
                      TYPE& result_value) {
    // iterate until we encounter the string delimiter to figure out the string
    // length
    const auto* end = static_cast<const_data_ptr_t>(std::memchr(
      input, SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::STRING_DELIMITER),
      input_size));
    D_ASSERT(end);
    const idx_t str_len = end - input;
    // now allocate the string data and fill it with the decoded data
    result_value = StringVector::EmptyString(result, str_len);
    auto str_data = data_ptr_cast(result_value.GetDataWriteable());
    if (str_len >= 4 * SwarWord::SIZE) {
      DecodeBlocks<FLIP_BYTES, 4 * SwarWord::SIZE>(input, str_len, str_data);
    } else if (str_len >= SwarWord::SIZE) {
      DecodeBlocks<FLIP_BYTES, SwarWord::SIZE>(input, str_len, str_data);
    } else if (str_len >= SwarWord::SIZE / 2) {
      DecodeBlocks<FLIP_BYTES, SwarWord::SIZE / 2>(input, str_len, str_data);
    } else {
      for (idx_t pos = 0; pos < str_len; pos++) {
        DecodeBlock<FLIP_BYTES, 1>(input + pos, str_data + pos);
      }
    }
    result_value.Finalize();
    return str_len + 1;
  }

 private:
  template<bool FLIP_BYTES, idx_t SIZE>
  static void DecodeBlock(const_data_ptr_t input, data_ptr_t result) {
    std::array<data_t, SIZE> block;
    std::memcpy(block.data(), input, SIZE);
    for (auto& byte : block) {
      byte = static_cast<data_t>(SortKeyWord::FlipByte<FLIP_BYTES>(byte) - 1);
    }
    std::memcpy(result, block.data(), SIZE);
  }

  template<bool FLIP_BYTES, idx_t SIZE>
  static void DecodeBlocks(const_data_ptr_t input, idx_t size,
                           data_ptr_t result) {
    const auto last = size - SIZE;
    for (idx_t pos = 0; pos < last; pos += SIZE) {
      DecodeBlock<FLIP_BYTES, SIZE>(input + pos, result + pos);
    }
    DecodeBlock<FLIP_BYTES, SIZE>(input + last, result + last);
  }
};

struct SortKeyBlobOperator {
  using TYPE = string_t;

  static constexpr bool MAY_LOSE_BITS = false;

  //! Number of words processed per iteration of the bulk loops
  static constexpr idx_t BLOCK = 4;
  static constexpr idx_t BLOCK_SIZE = BLOCK * SwarWord::SIZE;

  static idx_t GetEncodeLength(TYPE input) {
    auto input_data = const_data_ptr_cast(input.GetDataUnsafe());
    auto input_size = input.GetSize();
    idx_t escaped_characters = 0;
    idx_t pos = 0;
    for (; pos + BLOCK_SIZE <= input_size; pos += BLOCK_SIZE) {
      // the per-byte counts of an entire block fit in a single word, so we only
      // sum them up once
      uint64_t flagged = 0;
      for (idx_t w = 0; w < BLOCK; w++) {
        flagged += SortKeyWord::EscapedBytes(
                     Load<uint64_t>(input_data + pos + w * SwarWord::SIZE)) >>
                   7;
      }
      escaped_characters += SwarWord::SumBytes(flagged);
    }
    for (; pos + SwarWord::SIZE <= input_size; pos += SwarWord::SIZE) {
      escaped_characters += SwarWord::CountFlagged(
        SortKeyWord::EscapedBytes(Load<uint64_t>(input_data + pos)));
    }
    for (; pos < input_size; pos++) {
      // we escape both \x00 and \x01
      escaped_characters +=
        input_data[pos] <= SortKeyWord::BLOB_ESCAPE_CHARACTER ? 1 : 0;
    }
    return input_size + escaped_characters + 1;
  }

  //! Blobs are copied verbatim, except for \x00 and \x01 which are prefixed
  //! with an escape character. Escapes are rare, so we copy word-at-a-time and
  //! only fall back to per-byte handling at an escape.
  template<bool FLIP_BYTES>
  static idx_t Encode(data_ptr_t result, TYPE input) {
    auto input_data = const_data_ptr_cast(input.GetDataUnsafe());
    auto input_size = input.GetSize();
    idx_t result_offset = 0;
    idx_t pos = 0;
    while (pos + SwarWord::SIZE <= input_size) {
      // bulk-copy BLOCK words at a time for as long as none of them contain a
      // byte to escape
      while (pos + BLOCK_SIZE <= input_size) {
        uint64_t words[BLOCK];
        uint64_t escapes = 0;
        for (idx_t w = 0; w < BLOCK; w++) {
          words[w] = Load<uint64_t>(input_data + pos + w * SwarWord::SIZE);
          escapes |= SortKeyWord::EscapedBytes(words[w]);
        }
        if (escapes) {
          break;
        }
        for (idx_t w = 0; w < BLOCK; w++) {
          Store<uint64_t>(SortKeyWord::FlipWord<FLIP_BYTES>(words[w]),
                          result + result_offset + w * SwarWord::SIZE);
        }
        pos += BLOCK_SIZE;
        result_offset += BLOCK_SIZE;
      }
      if (pos + SwarWord::SIZE > input_size) {
        break;
      }
      // we have at least one full word of input left, and hence at least SIZE +
      // 1 bytes of result space, so we can always write out a full word -
      // overshooting bytes are overwritten below
      const auto word = Load<uint64_t>(input_data + pos);
      Store<uint64_t>(SortKeyWord::FlipWord<FLIP_BYTES>(word),
                      result + result_offset);
      const auto escapes = SortKeyWord::EscapedBytes(word);
      if (!escapes) {
        pos += SwarWord::SIZE;
        result_offset += SwarWord::SIZE;
        continue;
      }
      // escape the first flagged byte - the remainder of the word is
      // re-processed in the next iteration
      const auto escape_pos = SwarWord::FirstFlagged(escapes);
      result_offset += escape_pos;
      result[result_offset++] =
        SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::BLOB_ESCAPE_CHARACTER);
      result[result_offset++] =
        SortKeyWord::FlipByte<FLIP_BYTES>(input_data[pos + escape_pos]);
      pos += escape_pos + 1;
    }
    for (; pos < input_size; pos++) {
      if (input_data[pos] <= SortKeyWord::BLOB_ESCAPE_CHARACTER) {
        // we escape both \x00 and \x01 with \x01
        result[result_offset++] =
          SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::BLOB_ESCAPE_CHARACTER);
      }
      result[result_offset++] =
        SortKeyWord::FlipByte<FLIP_BYTES>(input_data[pos]);
    }
    result[result_offset++] =
      SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::STRING_DELIMITER);
    return result_offset;
  }

  template<bool FLIP_BYTES>
  static idx_t GetPlainLength(const_data_ptr_t input, idx_t input_size) {
    idx_t pos = 0;
    for (; pos + SwarWord::SIZE <= input_size; pos += SwarWord::SIZE) {
      const auto word =
        SortKeyWord::FlipWord<FLIP_BYTES>(Load<uint64_t>(input + pos));
      if (const auto escapes = SortKeyWord::EscapedBytes(word)) {
        return pos + SwarWord::FirstFlagged(escapes);
      }
    }
    return pos;
  }

  template<bool FLIP_BYTES>
  static idx_t Decode(const_data_ptr_t input, idx_t input_size, Vector& result,
                      TYPE& result_value) {
    const auto string_delimiter =
      SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::STRING_DELIMITER);
    const auto escape_character =
      SortKeyWord::FlipByte<FLIP_BYTES>(SortKeyWord::BLOB_ESCAPE_CHARACTER);
    const auto plain_len = GetPlainLength<FLIP_BYTES>(input, input_size);
    D_ASSERT(plain_len < input_size);
    idx_t encoded_len = plain_len;
    idx_t escapes = 0;
    for (bool escaped = false;
         escaped || input[encoded_len] != string_delimiter; encoded_len++) {
      D_ASSERT(encoded_len + 1 < input_size);
      escaped = !escaped && input[encoded_len] == escape_character;
      escapes += escaped;
    }
    result_value = StringVector::EmptyString(result, encoded_len - escapes);
    const auto str_data = data_ptr_cast(result_value.GetDataWriteable());
    idx_t pos = 0;
    for (; pos < plain_len; pos++) {
      str_data[pos] = SortKeyWord::FlipByte<FLIP_BYTES>(input[pos]);
    }
    idx_t result_pos = plain_len;
    for (bool escaped = false; pos < encoded_len; pos++) {
      str_data[result_pos] = SortKeyWord::FlipByte<FLIP_BYTES>(input[pos]);
      escaped = !escaped && input[pos] == escape_character;
      result_pos += !escaped;
    }
    result_value.Finalize();
    return encoded_len + 1;
  }
};

}  // namespace duckdb
