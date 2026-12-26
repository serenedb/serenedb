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

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/storage/arena_allocator.hpp"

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
		return AddString({data, len});
	}

	string_t AddString(std::string_view data) {
		return CheckString(AddBlob(data));
	}

	string_t CopyString(string_t data) {
		return CheckString(CopyBlob(data));
	}

	string_t AddBlob(const char *data, idx_t len) {
		return AddBlob({data, len});
	}

	string_t AddBlob(std::string_view data) {
		return allocator.MakeString(data);
	}

	string_t CopyBlob(string_t data) {
		return allocator.CopyString(data);
	}

	string_t EmptyString(idx_t len) {
		return allocator.EmptyString(len);
	}

	//! Size of strings
	DUCKDB_API idx_t SizeInBytes() const;
	//! Total allocation size (cached)
	DUCKDB_API idx_t AllocationSize() const;

	DUCKDB_API ArenaAllocator &GetAllocator() {
		return allocator;
	}

private:
	static string_t CheckString(string_t data) {
		D_ASSERT(Value::StringIsValid(data.AsView()));
		return data;
	}

	ArenaAllocator allocator;
};

} // namespace duckdb
