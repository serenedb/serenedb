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

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace tests {

class GuardedMemory {
 public:
  explicit GuardedMemory(size_t size) {
    const auto page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    _size = (size + page - 1) / page * page + 2 * page;
    _base =
      static_cast<irs::byte_type*>(mmap(nullptr, _size, PROT_READ | PROT_WRITE,
                                        MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    SDB_VERIFY(_base != MAP_FAILED, "mmap");
    _begin = _base + page;
    _end = _base + _size - page;
    SDB_VERIFY(mprotect(_base, page, PROT_NONE) == 0, "mprotect");
    SDB_VERIFY(mprotect(_end, page, PROT_NONE) == 0, "mprotect");
  }

  GuardedMemory(const GuardedMemory&) = delete;
  GuardedMemory& operator=(const GuardedMemory&) = delete;

  ~GuardedMemory() { munmap(_base, _size); }

  void ForbidWrites() {
    SDB_VERIFY(
      mprotect(_begin, static_cast<size_t>(_end - _begin), PROT_READ) == 0,
      "mprotect");
  }

  template<typename T = irs::byte_type>
  T* First() {
    return reinterpret_cast<T*>(_begin);
  }

  template<typename T = irs::byte_type>
  T* Last(size_t count) {
    return reinterpret_cast<T*>(_end - count * sizeof(T));
  }

 private:
  irs::byte_type* _base;
  irs::byte_type* _begin;
  irs::byte_type* _end;
  size_t _size;
};

}  // namespace tests
