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

#include <string_view>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

//! A string heap is the owner of a set of strings, strings can be inserted into
//! it On every insert, a pointer to the inserted string is returned The
//! returned pointer will remain valid until the StringHeap is destroyed
class StringHeap {
 public:
  explicit StringHeap(Allocator& allocator = Allocator::DefaultAllocator())
    : allocator(allocator) {}

  void Destroy() { allocator.Destroy(); }
  void Move(StringHeap& other) { other.allocator.Move(allocator); }

  string_t AddString(const char* data, idx_t len) {
    return AddString({data, len});
  }

  string_t AddString(std::string_view data) {
    return CheckString(AddBlob(data));
  }

  string_t CopyString(string_t data) { return CheckString(CopyBlob(data)); }

  string_t AddBlob(const char* data, idx_t len) { return AddBlob({data, len}); }

  string_t AddBlob(std::string_view data) { return allocator.MakeString(data); }

  string_t CopyBlob(string_t data) { return allocator.CopyString(data); }

  string_t EmptyString(idx_t len) { return allocator.EmptyString(len); }

  //! Size of strings
  idx_t SizeInBytes() const { return allocator.SizeInBytes(); }
  //! Total allocation size (cached)
  idx_t AllocationSize() const { return allocator.AllocationSize(); }

  ArenaAllocator& GetAllocator() { return allocator; }

 private:
  static string_t CheckString(string_t data) {
    D_ASSERT(Value::StringIsValid(data.AsView()));
    return data;
  }

  ArenaAllocator allocator;
};

}  // namespace duckdb
