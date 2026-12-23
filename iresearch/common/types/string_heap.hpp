//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/string_heap.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/storage/arena_allocator.hpp"

#include <concepts>
#include <string_view>

namespace duckdb {
//! A string heap is the owner of a set of strings, strings can be inserted into
//! it On every insert, a pointer to the inserted string is returned The
//! returned pointer will remain valid until the StringHeap is destroyed
class StringHeap {
public:
	DUCKDB_API explicit StringHeap(Allocator &allocator = Allocator::DefaultAllocator());

	DUCKDB_API void Destroy();
	DUCKDB_API void Move(StringHeap &other);

	string_t AddString(const char *data, idx_t len) {
		return AddString(std::string_view{data, len});
	}

	string_t AddString(std::string_view data) {
		auto result = AddBlob(data);
		D_ASSERT(Value::StringIsValid(result.GetData(), result.GetSize()));
		return result;
	}

	string_t AddString(std::same_as<string_t> auto data) {
		D_ASSERT(Value::StringIsValid(data.GetData(), data.GetSize()));
		return AddBlob(data);
	}

	string_t AddBlob(const char *data, idx_t len) {
		return AddBlob(std::string_view{data, len});
	}

	string_t AddBlob(std::string_view data) {
		return allocator.MakeString(data);
	}

	string_t AddBlob(std::same_as<string_t> auto data) {
		return data.IsInlined() ? data : allocator.CopyLongString(data);
	}

	inline string_t EmptyString(idx_t len) {
		if (len <= string_t::INLINE_LENGTH) {
			return string_t(UnsafeNumericCast<uint32_t>(len));
		}
		return CreateEmptyStringInHeap(len);
	}

	inline string_t CreateEmptyStringInHeap(idx_t len) {
		D_ASSERT(len > string_t::INLINE_LENGTH);
		if (len > string_t::MAX_STRING_SIZE) {
			string_t::ThrowTooLarge(len);
		}
		string_t result{UnsafeNumericCast<uint32_t>(len)};
		result.SetPointer(char_ptr_cast(allocator.Allocate(len)));
		return result;
	}

	//! Size of strings
	DUCKDB_API idx_t SizeInBytes() const;
	//! Total allocation size (cached)
	DUCKDB_API idx_t AllocationSize() const;

	DUCKDB_API ArenaAllocator &GetAllocator() {
		return allocator;
	}

private:
	ArenaAllocator allocator;
};

} // namespace duckdb
