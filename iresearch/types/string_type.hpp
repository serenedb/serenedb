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

#include <absl/base/attributes.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <string_view>
#include <utility>

#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/char_traits_u8.hpp"

namespace duckdb {

struct string_t {
  friend struct StringComparisonOperators;

 public:
  static constexpr idx_t PREFIX_BYTES = 4 * sizeof(char);
  static constexpr idx_t INLINE_BYTES = 12 * sizeof(char);
  static constexpr idx_t HEADER_SIZE = sizeof(uint32_t) + PREFIX_BYTES;
  static constexpr idx_t MAX_STRING_SIZE = std::numeric_limits<uint32_t>::max();
  [[noreturn]] static void ThrowTooLarge(idx_t size,
                                         std::string_view function = {});
  static uint32_t CheckedSize(idx_t size, std::string_view function = {}) {
    if (size > MAX_STRING_SIZE) [[unlikely]] {
      ThrowTooLarge(size, function);
    }
    return static_cast<uint32_t>(size);
  }
  static string_t Unsafe(std::string_view data) {
    return string_t(data.data(), UnsafeNumericCast<uint32_t>(data.size()));
  }
  static string_t Safe(std::string_view data) {
    return string_t(data.data(), CheckedSize(data.size()));
  }
  static constexpr idx_t PREFIX_LENGTH = PREFIX_BYTES;
  static constexpr idx_t INLINE_LENGTH = INLINE_BYTES;

  string_t() = default;
  explicit string_t(uint32_t len) { SetWords(len, 0); }
  string_t(const char* data, uint32_t len) {
    D_ASSERT(data || len == 0);
    if (len > INLINE_LENGTH) {
      SetWords(PrefixWord(data, len), reinterpret_cast<uintptr_t>(data));
    } else if (len == 0) {
      SetWords(0, 0);
    } else if (const char* readable = ReadableWithinPage(data, INLINE_BYTES)) {
      SetInlined(readable, len);
    } else {
      *this = CopyInlined(data, len);
    }
  }

  string_t(
    const char* data)  // NOLINT: Allow implicit conversion from `const char*`
    : string_t(data, UnsafeNumericCast<uint32_t>(strlen(data))) {}
  string_t(const std::string&
             value)  // NOLINT: Allow implicit conversion from `const char*`
    : string_t(value.c_str(), UnsafeNumericCast<uint32_t>(value.size())) {}
  string_t(std::string_view value)  // NOLINT: Allow implicit conversion from
                                    // `std::string_view`
    : string_t(value.data(), UnsafeNumericCast<uint32_t>(value.size())) {}

  [[gnu::always_inline]] void SetInlined(const char* readable, uint32_t len) {
    D_ASSERT(len <= INLINE_LENGTH);
    const auto& mask = INLINED_MASKS[len];
    SetWords(PrefixWord(readable, len) & mask[0],
             absl::little_endian::Load64(readable + PREFIX_BYTES) & mask[1]);
  }

  bool IsInlined() const { return GetSize() <= INLINE_LENGTH; }

  const char* GetData() const {
    return IsInlined() ? const_char_ptr_cast(value.inlined.inlined)
                       : value.pointer.ptr;
  }
  const char* GetDataUnsafe() const { return GetData(); }

  const char* GetDataBranchless() const {
    const auto inlined = reinterpret_cast<uintptr_t>(GetPrefix());
    const auto stored = value.words[1];
    const bool is_inlined = IsInlined();
    return reinterpret_cast<const char*>(
      __builtin_unpredictable(is_inlined) ? inlined : stored);
  }

  char* GetDataWriteable() const {
    return IsInlined() ? (char*)value.inlined.inlined
                       : value.pointer.ptr;  // NOLINT
  }

  const char* GetPrefix() const { return value.inlined.inlined; }

  char* GetPrefixWriteable() { return value.inlined.inlined; }

  uint32_t GetPrefixIntegerComparable() const {
    return absl::big_endian::Load32(GetPrefix());
  }

  idx_t GetSize() const { return value.inlined.length; }

  void SetSizeAndFinalize(uint32_t size, idx_t allocated_size) {
    if (allocated_size > INLINE_LENGTH) {
      *this = string_t(value.pointer.ptr, size);
      return;
    }
    value.inlined.length = size;
    Finalize();
  }

  bool Empty() const { return value.inlined.length == 0; }

  std::string GetString() const { return std::string(GetData(), GetSize()); }

  explicit operator std::string() const { return GetString(); }

  std::string_view AsView() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
    return std::string_view(GetData(), GetSize());
  }

  std::basic_string_view<data_t, CharTraitsU8> AsBytesView() const {
    return std::basic_string_view<data_t, CharTraitsU8>(
      const_data_ptr_cast(GetData()), GetSize());
  }

  char* GetPointer() const {
    D_ASSERT(!IsInlined());
    return value.pointer.ptr;
  }

  void SetPointer(char* new_ptr) {
    D_ASSERT(!IsInlined());
    value.pointer.ptr = new_ptr;
  }

  void Finalize() {
    const auto len = value.inlined.length;
    if (len > INLINE_LENGTH) {
      value.words[0] = PrefixWord(value.pointer.ptr, len);
      return;
    }
    const auto& mask = INLINED_MASKS[len];
    SetWords(value.words[0] & mask[0], value.words[1] & mask[1]);
  }

  void Verify() const;
  //! Verify also in release mode
  void ForceVerify() const;
  void VerifyUTF8() const;
  void VerifyCharacters() const;

  struct StringComparisonOperators {
    static inline bool Equals(const string_t& a, const string_t& b) {
      uint64_t a_bulk_comp = Load<uint64_t>(const_data_ptr_cast(&a));
      uint64_t b_bulk_comp = Load<uint64_t>(const_data_ptr_cast(&b));
      if (a_bulk_comp != b_bulk_comp) {
        // Either length or prefix are different -> not equal
        return false;
      }
      // they have the same length and same prefix!
      a_bulk_comp = Load<uint64_t>(const_data_ptr_cast(&a) + 8u);
      b_bulk_comp = Load<uint64_t>(const_data_ptr_cast(&b) + 8u);
      if (a_bulk_comp == b_bulk_comp) {
        // either they are both inlined (so compare equal) or point to the same
        // string (so compare equal)
        return true;
      }
      if (!a.IsInlined()) {
        // 'long' strings of the same length -> compare pointed value
        if (memcmp(a.value.pointer.ptr, b.value.pointer.ptr, a.GetSize()) ==
            0) {
          return true;
        }
      }
      // either they are short string of same length but different content
      //     or they point to string with different content
      //     either way, they can't represent the same underlying string
      return false;
    }
    // compare up to shared length. if still the same, compare lengths
    static int8_t Compare(const string_t& left, const string_t& right) {
      const uint32_t left_length = UnsafeNumericCast<uint32_t>(left.GetSize());
      const uint32_t right_length =
        UnsafeNumericCast<uint32_t>(right.GetSize());
      const uint32_t min_length = std::min<uint32_t>(left_length, right_length);

      uint32_t a_prefix = Load<uint32_t>(const_data_ptr_cast(left.GetPrefix()));
      uint32_t b_prefix =
        Load<uint32_t>(const_data_ptr_cast(right.GetPrefix()));

      // Check on prefix -----
      // We don't need to mask since:
      // if the prefix is greater(after bswap), it will stay greater regardless
      // of the extra bytes if the prefix is smaller(after bswap), it will stay
      // smaller regardless of the extra bytes if the prefix is equal, the extra
      // bytes are guaranteed to be /0 for the shorter one

      if (a_prefix != b_prefix) {
        return absl::big_endian::ToHost32(a_prefix) >
                   absl::big_endian::ToHost32(b_prefix)
                 ? 1
                 : -1;
      }
      if (min_length > PREFIX_LENGTH) {
        const auto a_rest =
          Load<uint64_t>(const_data_ptr_cast(left.GetData()) + PREFIX_LENGTH);
        const auto b_rest =
          Load<uint64_t>(const_data_ptr_cast(right.GetData()) + PREFIX_LENGTH);
        if (a_rest != b_rest) {
          return absl::big_endian::ToHost64(a_rest) >
                     absl::big_endian::ToHost64(b_rest)
                   ? 1
                   : -1;
        }
      }
      if (min_length > INLINE_LENGTH) {
        const auto memcmp_res =
          memcmp(left.GetData() + INLINE_LENGTH,
                 right.GetData() + INLINE_LENGTH, min_length - INLINE_LENGTH);
        if (memcmp_res != 0) {
          return memcmp_res > 0 ? 1 : -1;
        }
      }
      return left_length == right_length  ? 0
             : left_length > right_length ? 1
                                          : -1;
    }

    static bool GreaterThan(const string_t& left, const string_t& right) {
      return Compare(left, right) > 0;
    }
  };

  bool operator==(const string_t& r) const {
    return StringComparisonOperators::Equals(*this, r);
  }

  bool operator>(const string_t& r) const {
    return StringComparisonOperators::GreaterThan(*this, r);
  }
  bool operator<(const string_t& r) const { return r > *this; }
  bool operator<=(const string_t& r) const { return !(r < *this); }
  bool operator>=(const string_t& r) const { return !(*this < r); }

  template<typename H>
  [[gnu::always_inline]] friend H AbslHashValue(H state,
                                                const string_t& value) {
    if constexpr (requires {
                    H::combine_inline_string(std::move(state), nullptr);
                  }) {
      if (value.IsInlined()) {
        return H::combine_inline_string(std::move(state),
                                        const_data_ptr_cast(&value));
      }
    }
    return H::combine(std::move(state), value.AsView());
  }

 private:
  static constexpr auto INLINED_MASKS = [] {
    std::array<std::array<uint64_t, 2>, INLINE_BYTES + 1> masks{};
    for (idx_t len = 0; len <= INLINE_BYTES; len++) {
      for (idx_t byte = 0; byte < sizeof(uint32_t) + len; byte++) {
        masks[len][byte / 8] |= uint64_t(0xFF) << (byte % 8 * 8);
      }
    }
    return masks;
  }();

  static string_t CopyInlined(const char* data, uint32_t len) {
    string_t result(len);
    memcpy(result.value.inlined.inlined, data, len);
    return result;
  }
  static uint64_t PrefixWord(const char* data, uint32_t len) {
    return uint64_t(absl::little_endian::Load32(data)) << 32 | len;
  }
  void SetWords(uint64_t head, uint64_t tail) {
    value.words[0] = head;
    value.words[1] = tail;
  }

  union {
    struct {
      uint32_t length;
      char prefix[4];
      char* ptr;
    } pointer;
    struct {
      uint32_t length;
      char inlined[12];
    } inlined;
    uint64_t words[2];
  } value;
};

}  // namespace duckdb
