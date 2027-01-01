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
#include <span>

#include "iresearch/formats/ivf/cuda/rotation.hpp"
#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/formats/ivf/quantizers/panorama_shape.hpp"

namespace irs::cuda {

class PanoramaPacker {
 public:
  PanoramaPacker(Context& context, uint32_t d, const PanoramaShape& shape,
                 const float* rotation);

  std::span<const float> Pack(const float* rows, uint32_t n);

  std::span<const float> Finish();

  uint32_t Pending() const noexcept { return _pending; }

 private:
  size_t PackedFloats(size_t rows) const noexcept {
    return rows * (size_t{1} + _shape.levels + _d);
  }

  void PackBatches(const float* rows, uint32_t filled, uint32_t packed);

  Context& _context;
  uint32_t _d;
  uint32_t _pending = 0;
  PanoramaShape _shape;
  Rotation _rotation;
  DeviceBuffer<float> _rotated;
  DeviceBuffer<float> _tail;
  DeviceBuffer<float> _packed;
  PinnedBuffer<float> _host;
};

}  // namespace irs::cuda
