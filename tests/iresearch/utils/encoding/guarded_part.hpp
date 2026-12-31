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

#include <sys/mman.h>
#include <unistd.h>

#include <cstddef>
#include <cstring>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests {

class GuardedPart {
 public:
  static constexpr size_t kReadable = 64;

  explicit GuardedPart(std::span<const irs::byte_type> bytes) {
    const auto page = static_cast<size_t>(::sysconf(_SC_PAGESIZE));
    const size_t inside =
      (bytes.size() + kReadable + page - 1) / page * page;
    _size = inside + page;
    _pages = static_cast<irs::byte_type*>(
      ::mmap(nullptr, _size, PROT_READ | PROT_WRITE,
             MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    SDB_ASSERT(_pages != MAP_FAILED);
    std::memset(_pages, 0xA5, inside);
    _part = _pages + inside - kReadable - bytes.size();
    if (!bytes.empty()) {
      std::memcpy(_part, bytes.data(), bytes.size());
    }
    EXPECT_EQ(0, ::mprotect(_pages + inside, page, PROT_NONE));
  }

  GuardedPart(const GuardedPart&) = delete;
  GuardedPart& operator=(const GuardedPart&) = delete;

  ~GuardedPart() { ::munmap(_pages, _size); }

  const irs::byte_type* Data() const noexcept { return _part; }

 private:
  irs::byte_type* _pages;
  irs::byte_type* _part;
  size_t _size;
};

}  // namespace tests
