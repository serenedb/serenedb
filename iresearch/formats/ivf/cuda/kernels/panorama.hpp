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

#include <cuda_runtime_api.h>

#include <cstdint>

#include "iresearch/formats/ivf/quantizers/panorama_shape.hpp"

namespace irs::cuda {

void PackPanorama(PanoramaShape shape, uint32_t d, const float* tail,
                  uint32_t pending, const float* rows, uint32_t filled,
                  uint32_t packed, float* payload, cudaStream_t stream);

}  // namespace irs::cuda
