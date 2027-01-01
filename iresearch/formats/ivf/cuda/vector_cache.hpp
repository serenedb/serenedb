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

#include <cstddef>
#include <cstdint>

#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::cuda {

inline constexpr size_t kReservedDeviceBytes = size_t{512} << 20;

class VectorCache {
 public:
  VectorCache() = default;

  VectorCache(size_t capacity, uint32_t d) : _capacity{capacity}, _d{d} {
    const size_t floats = capacity * d;
    if (floats * sizeof(float) + kReservedDeviceBytes <= FreeDeviceBytes()) {
      _rows = TryAllocateDevice<float>(floats, "allocating the vector cache");
    }
  }

  float* Append(size_t n) {
    if (!_rows) {
      return nullptr;
    }
    SDB_ASSERT(_size + n <= _capacity);
    float* rows = _rows.get() + _size * _d;
    _size += n;
    return rows;
  }

  const float* Rows() const noexcept { return _rows.get(); }

  size_t Size() const noexcept { return _size; }

 private:
  DeviceBuffer<float> _rows;
  size_t _capacity = 0;
  size_t _size = 0;
  uint32_t _d = 0;
};

}  // namespace irs::cuda
