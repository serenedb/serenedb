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

#include "iresearch/utils/memory/tracked.hpp"

namespace irs::quantizers {

struct PqCodebook {
  PqCodebook(uint32_t d, uint32_t m, uint32_t nbits);

  uint32_t d;
  uint32_t m;
  uint32_t nbits;
  uint32_t dsub;
  uint32_t ksub;
  uint32_t code_size;
  TrackedVector<float> centroids;
  TrackedVector<float> transposed;
};

void TransposeCentroids(const PqCodebook& pq, float* out);

void TransposePqCentroids(PqCodebook& pq);

void TrainPq(PqCodebook& pq, const float* x, size_t n, uint32_t niter);

void ComputePqCodes(const PqCodebook& pq, const float* x, uint8_t* codes,
                    size_t n);

void DecodePq(const PqCodebook& pq, const uint8_t* code, float* x);

void PqInnerProducts(const PqCodebook& pq, const float* x, float* table);

}  // namespace irs::quantizers
