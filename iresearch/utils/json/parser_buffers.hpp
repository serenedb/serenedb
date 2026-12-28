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

#include <string_view>

#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/json/ranges.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/string/util.hpp"
#include "simdjson.h"

namespace duckdb {

struct JSONParserBuffers {
  explicit JSONParserBuffers(Allocator& allocator_p)
    : allocator(allocator_p), callbacks{Allocate, Deallocate, this} {}

  static void* Allocate(void* context, size_t size) noexcept {
    auto& buffers = *static_cast<JSONParserBuffers*>(context);
    try {
      return buffers.allocator.AllocateData(size);
    } catch (std::exception& ex) {
      buffers.error = ErrorData(ex);
      return nullptr;
    }
  }
  static void Deallocate(void* context, void* pointer, size_t size) noexcept {
    static_cast<JSONParserBuffers*>(context)->allocator.FreeData(
      static_cast<data_ptr_t>(pointer), size);
  }

  void ThrowIfFailed(simdjson::error_code code) {
    if (code == simdjson::MEMALLOC && error.HasError()) [[unlikely]] {
      ThrowError();
    }
  }
  [[noreturn, gnu::noinline]] void ThrowError() {
    auto failure = std::move(error);
    error = ErrorData();
    failure.Throw();
  }

  Allocator& allocator;
  simdjson::buffer_allocator callbacks;
  ErrorData error;
};

inline std::string_view TrimJSONToken(std::string_view token) {
  while (!token.empty() && IsJsonSpace(token.back())) {
    token.remove_suffix(1);
  }
  return token;
}

}  // namespace duckdb
