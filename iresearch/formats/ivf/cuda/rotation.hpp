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
#include <vector>

#include "iresearch/formats/ivf/cuda/runtime.hpp"

namespace irs::cuda {

class Rotation {
 public:
  Rotation(Context& context, uint32_t d, const float* matrix);

  void Apply(const float* rows, uint32_t count, float* out);

 private:
  Context& _context;
  uint32_t _d;
  DeviceBuffer<float> _matrix;
};

////////////////////////////////////////////////////////////////////////////////

class HostRotation {
 public:
  HostRotation(uint32_t d, const float* matrix);

  const float* Apply(size_t n, const float* rows);

 private:
  void Rotate(uint32_t count, const float* rows, float* out);

  size_t Bytes(size_t rows) const noexcept { return rows * _d * sizeof(float); }

  uint32_t _d;
  Context _context;
  Rotation _rotation;
  DeviceBuffer<float> _input;
  DeviceBuffer<float> _output;
  std::vector<float> _rotated;
};

}  // namespace irs::cuda
