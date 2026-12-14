//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/string_type.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/assert.hpp"
#include "iresearch/common/bswap.hpp"
#include "iresearch/common/char_traits_u8.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/helper.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/read_within_page.hpp"
#include "iresearch/common/types/hash.hpp"

#include <absl/base/attributes.h>
#include <absl/base/internal/endian.h>

#include <cstring>
#include <algorithm>
#include <string_view>

namespace duckdb {

struct string_t {
	friend struct StringComparisonOperators;

public:
	static constexpr idx_t PREFIX_BYTES = 4 * sizeof(char);
	static constexpr idx_t INLINE_BYTES = 12 * sizeof(char);
	static constexpr idx_t HEADER_SIZE = sizeof(uint32_t) + PREFIX_BYTES;
	static constexpr idx_t MAX_STRING_SIZE = NumericLimits<uint32_t>::Maximum();
	[[noreturn]] DUCKDB_API static void ThrowTooLarge(idx_t size);
	static string_t Unsafe(std::string_view data) {
		return string_t(data.data(), UnsafeNumericCast<uint32_t>(data.size()));
	}
	static string_t Safe(std::string_view data) {
		if (data.size() > MAX_STRING_SIZE) {
			ThrowTooLarge(data.size());
		}
		return Unsafe(data);
	}
#ifndef DUCKDB_DEBUG_NO_INLINE
	static constexpr idx_t PREFIX_LENGTH = PREFIX_BYTES;
	static constexpr idx_t INLINE_LENGTH = INLINE_BYTES;
#else
	static constexpr idx_t PREFIX_LENGTH = 0;
	static constexpr idx_t INLINE_LENGTH = 0;
#endif

	string_t() = default;
	explicit string_t(uint32_t len) {
		value.inlined.length = len;
		memset(value.inlined.inlined, 0, INLINE_BYTES);
	}
	string_t(const char *data, uint32_t len) {
		value.inlined.length = len;
		D_ASSERT(data || GetSize() == 0);
		if (IsInlined()) {
			if (GetSize() != 0) {
				if (const char *readable = ReadableWithinPage(data, INLINE_BYTES)) {
					SetInlined(readable, len);
					return;
				}
			}
			// zero initialize the prefix first
			// this makes sure that strings with length smaller than 4 still have an equal prefix
			memset(value.inlined.inlined, 0, INLINE_BYTES);
			if (GetSize() == 0) {
				return;
			}
			// small string: inlined
			memcpy(value.inlined.inlined, data, GetSize());
		} else {
			// large string: store pointer
#ifndef DUCKDB_DEBUG_NO_INLINE
			memcpy(value.pointer.prefix, data, PREFIX_LENGTH);
#else
			memset(value.pointer.prefix, 0, PREFIX_BYTES);
#endif
			value.pointer.ptr = (char *)data; // NOLINT
		}
	}

	string_t(const char *data) // NOLINT: Allow implicit conversion from `const char*`
	    : string_t(data, UnsafeNumericCast<uint32_t>(strlen(data))) {
	}
	string_t(const std::string &value) // NOLINT: Allow implicit conversion from `const char*`
	    : string_t(value.c_str(), UnsafeNumericCast<uint32_t>(value.size())) {
	}
	string_t(std::string_view value) // NOLINT: Allow implicit conversion from `std::string_view`
	    : string_t(value.data(), UnsafeNumericCast<uint32_t>(value.size())) {
	}

	[[gnu::always_inline]] void SetInlined(const char *readable, uint32_t len) {
		D_ASSERT(len <= INLINE_LENGTH);
		const uint32_t bits = len * 8;
		uint64_t head = absl::little_endian::Load64(readable);
		uint32_t tail = absl::little_endian::Load32(readable + sizeof(head));
		head &= bits >= 64 ? ~uint64_t(0) : (uint64_t(1) << bits) - 1;
		tail &= bits <= 64 ? 0 : static_cast<uint32_t>((uint64_t(1) << (bits - 64)) - 1);
		value.inlined.length = len;
		absl::little_endian::Store64(value.inlined.inlined, head);
		absl::little_endian::Store32(value.inlined.inlined + sizeof(head), tail);
	}

	bool IsInlined() const {
		return GetSize() <= INLINE_LENGTH;
	}

	const char *GetData() const {
		return IsInlined() ? const_char_ptr_cast(value.inlined.inlined) : value.pointer.ptr;
	}
	const char *GetDataUnsafe() const {
		return GetData();
	}

	char *GetDataWriteable() const {
		return IsInlined() ? (char *)value.inlined.inlined : value.pointer.ptr; // NOLINT
	}

	const char *GetPrefix() const {
		return value.inlined.inlined;
	}

	char *GetPrefixWriteable() {
		return value.inlined.inlined;
	}

	uint32_t GetPrefixIntegerComparable() const {
#ifdef DUCKDB_DEBUG_NO_INLINE
		return 0;
#else
		return BSwapIfLE(Load<uint32_t>(const_data_ptr_cast(GetPrefix())));
#endif
	}

	idx_t GetSize() const {
		return value.inlined.length;
	}

	void SetSizeAndFinalize(uint32_t size, idx_t allocated_size) {
		value.inlined.length = size;
		if (allocated_size > INLINE_LENGTH && IsInlined()) {
			//! Data was written to the 'value.pointer.ptr', has to be copied to the inlined bytes
			D_ASSERT(value.pointer.ptr);
			auto ptr = value.pointer.ptr;
			memcpy(GetDataWriteable(), ptr, size);
		}
		Finalize();
	}

	bool Empty() const {
		return value.inlined.length == 0;
	}

	std::string GetString() const {
		return std::string(GetData(), GetSize());
	}

	explicit operator std::string() const {
		return GetString();
	}

	std::string_view AsView() const ABSL_ATTRIBUTE_LIFETIME_BOUND {
		return std::string_view(GetData(), GetSize());
	}

	std::basic_string_view<data_t, CharTraitsU8> AsBytesView() const {
		return std::basic_string_view<data_t, CharTraitsU8>(const_data_ptr_cast(GetData()), GetSize());
	}

	char *GetPointer() const {
		D_ASSERT(!IsInlined());
		return value.pointer.ptr;
	}

	void SetPointer(char *new_ptr) {
		D_ASSERT(!IsInlined());
		value.pointer.ptr = new_ptr;
	}

	void Finalize() {
		// set trailing NULL byte
		if (GetSize() <= INLINE_LENGTH) {
			// fill prefix with zeros if the length is smaller than the prefix length
			memset(value.inlined.inlined + GetSize(), 0, INLINE_BYTES - GetSize());
		} else {
			// copy the data into the prefix
#ifndef DUCKDB_DEBUG_NO_INLINE
			auto dataptr = GetData();
			memcpy(value.pointer.prefix, dataptr, PREFIX_LENGTH);
#else
			memset(value.pointer.prefix, 0, PREFIX_BYTES);
#endif
		}
	}

	void Verify() const;
	//! Verify also in release mode
	void ForceVerify() const;
	void VerifyUTF8() const;
	void VerifyCharacters() const;

	struct StringComparisonOperators {
		static inline bool Equals(const string_t &a, const string_t &b) {
#ifdef DUCKDB_DEBUG_NO_INLINE
			if (a.GetSize() != b.GetSize()) {
				return false;
			}
			return (memcmp(a.GetData(), b.GetData(), a.GetSize()) == 0);
#endif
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
				// either they are both inlined (so compare equal) or point to the same string (so compare equal)
				return true;
			}
			if (!a.IsInlined()) {
				// 'long' strings of the same length -> compare pointed value
				if (memcmp(a.value.pointer.ptr, b.value.pointer.ptr, a.GetSize()) == 0) {
					return true;
				}
			}
			// either they are short string of same length but different content
			//     or they point to string with different content
			//     either way, they can't represent the same underlying string
			return false;
		}
		// compare up to shared length. if still the same, compare lengths
		static int8_t Compare(const string_t &left, const string_t &right) {
			const uint32_t left_length = UnsafeNumericCast<uint32_t>(left.GetSize());
			const uint32_t right_length = UnsafeNumericCast<uint32_t>(right.GetSize());
			const uint32_t min_length = std::min<uint32_t>(left_length, right_length);
			uint32_t compared = 0;

#ifndef DUCKDB_DEBUG_NO_INLINE
			uint32_t a_prefix = Load<uint32_t>(const_data_ptr_cast(left.GetPrefix()));
			uint32_t b_prefix = Load<uint32_t>(const_data_ptr_cast(right.GetPrefix()));

			// Check on prefix -----
			// We don't need to mask since:
			//	if the prefix is greater(after bswap), it will stay greater regardless of the extra bytes
			// 	if the prefix is smaller(after bswap), it will stay smaller regardless of the extra bytes
			//	if the prefix is equal, the extra bytes are guaranteed to be /0 for the shorter one

			if (a_prefix != b_prefix) {
				return BSwapIfLE(a_prefix) > BSwapIfLE(b_prefix) ? 1 : -1;
			}
			if (min_length > PREFIX_LENGTH) {
				const auto a_rest = Load<uint64_t>(const_data_ptr_cast(left.GetData()) + PREFIX_LENGTH);
				const auto b_rest = Load<uint64_t>(const_data_ptr_cast(right.GetData()) + PREFIX_LENGTH);
				if (a_rest != b_rest) {
					return BSwapIfLE(a_rest) > BSwapIfLE(b_rest) ? 1 : -1;
				}
			}
			compared = INLINE_LENGTH;
#endif
			if (min_length > compared) {
				const auto memcmp_res =
				    memcmp(left.GetData() + compared, right.GetData() + compared, min_length - compared);
				if (memcmp_res != 0) {
					return memcmp_res > 0 ? 1 : -1;
				}
			}
			return left_length == right_length ? 0 : left_length > right_length ? 1 : -1;
		}

		static bool GreaterThan(const string_t &left, const string_t &right) {
			return Compare(left, right) > 0;
		}
	};

	bool operator==(const string_t &r) const {
		return StringComparisonOperators::Equals(*this, r);
	}

	bool operator!=(const string_t &r) const {
		return !(*this == r);
	}

	bool operator>(const string_t &r) const {
		return StringComparisonOperators::GreaterThan(*this, r);
	}
	bool operator<(const string_t &r) const {
		return r > *this;
	}
	bool operator<=(const string_t &r) const {
		return !(r < *this);
	}
	bool operator>=(const string_t &r) const {
		return !(*this < r);
	}

private:
	union {
		struct {
			uint32_t length;
			char prefix[4];
			char *ptr;
		} pointer;
		struct {
			uint32_t length;
			char inlined[12];
		} inlined;
	} value;
};

} // namespace duckdb

namespace std {
template <>
struct hash<duckdb::string_t> {
	size_t operator()(const duckdb::string_t &val) const {
		return Hash(val);
	}
};
} // namespace std
