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
    data_t string_delimiter = SortKeyWord::STRING_DELIMITER;
    if (FLIP_BYTES) {
      string_delimiter = static_cast<data_t>(~string_delimiter);
    }
    idx_t pos;
    for (pos = 0; pos < input_size && input[pos] != string_delimiter; pos++) {
    }
    D_ASSERT(pos < input_size);
    idx_t str_len = pos;
    // now allocate the string data and fill it with the decoded data
    result_value = StringVector::EmptyString(result, str_len);
    auto str_data = data_ptr_cast(result_value.GetDataWriteable());
    for (pos = 0; pos < str_len; pos++) {
      if (FLIP_BYTES) {
        str_data[pos] = static_cast<data_t>((~input[pos]) - 1);
      } else {
        str_data[pos] = static_cast<data_t>(input[pos] - 1);
      }
    }
    result_value.Finalize();
    return pos + 1;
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
  static idx_t Decode(const_data_ptr_t input, idx_t input_size, Vector& result,
                      TYPE& result_value) {
    // scan until we find the delimiter, keeping in mind escapes
    data_t string_delimiter = SortKeyWord::STRING_DELIMITER;
    data_t escape_character = SortKeyWord::BLOB_ESCAPE_CHARACTER;
    if (FLIP_BYTES) {
      string_delimiter = static_cast<data_t>(~string_delimiter);
      escape_character = static_cast<data_t>(~escape_character);
    }
    idx_t blob_len = 0;
    idx_t pos;
    for (pos = 0; pos < input_size && input[pos] != string_delimiter; pos++) {
      blob_len++;
      if (input[pos] == escape_character) {
        // escape character - skip the next byte
        pos++;
        D_ASSERT(pos < input_size);
      }
    }
    D_ASSERT(pos < input_size);
    // now allocate the blob data and fill it with the decoded data
    result_value = StringVector::EmptyString(result, blob_len);
    auto str_data = data_ptr_cast(result_value.GetDataWriteable());
    for (idx_t input_pos = 0, result_pos = 0; input_pos < pos; input_pos++) {
      if (input[input_pos] == escape_character) {
        // if we encounter an escape character - copy the NEXT byte
        input_pos++;
      }
      if (FLIP_BYTES) {
        str_data[result_pos++] = static_cast<data_t>(~input[input_pos]);
      } else {
        str_data[result_pos++] = input[input_pos];
      }
    }
    result_value.Finalize();
    return pos + 1;
  }
};

}  // namespace duckdb
