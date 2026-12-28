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

#include "iresearch/types/string_heap.hpp"

#include <algorithm>
#include <cstring>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace duckdb {

StringHeap::StringHeap(Allocator& allocator) : allocator(allocator) {}

void StringHeap::Destroy() { allocator.Destroy(); }

void StringHeap::Move(StringHeap& other) { other.allocator.Move(allocator); }

idx_t StringHeap::SizeInBytes() const { return allocator.SizeInBytes(); }

idx_t StringHeap::AllocationSize() const { return allocator.AllocationSize(); }

}  // namespace duckdb
