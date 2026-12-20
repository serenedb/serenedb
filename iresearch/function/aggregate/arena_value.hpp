////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/storage/arena_allocator.hpp"

#include <cstring>

namespace duckdb {

template <typename T>
struct ArenaValue {
	T value;

	void Assign(ArenaAllocator &allocator, const T &val) {
		value = val;
	}
};

template <>
struct ArenaValue<string_t> {
	string_t value;
	idx_t capacity = 0;
	data_ptr_t data = nullptr;

	void Assign(ArenaAllocator &allocator, const string_t &val) {
		if (val.IsInlined()) {
			value = val;
			return;
		}
		const auto size = UnsafeNumericCast<uint32_t>(val.GetSize());
		if (capacity < size) {
			capacity = NextPowerOfTwo(size);
			data = allocator.Allocate(capacity);
		}
		std::memcpy(data, val.GetData(), size);
		value = string_t(const_char_ptr_cast(data), size);
	}
};

} // namespace duckdb
