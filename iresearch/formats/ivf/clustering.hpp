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

#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace irs {

void NormalizeRows(float* data, size_t n, uint32_t d);

std::span<const float> TrainableRows(std::span<const float> rows, size_t d,
                                     TrackedVector<float>& kept);

void KeepTrainableRows(ScratchVector<float>& rows, size_t d);

enum class ClusteringAlgo {
  Auto,
  Lloyd,
  FlatSuperKMeans,
};

void MatrixQr(int m, int n, float* a);

TrackedVector<float> MakeRotation(uint32_t d, uint32_t seed);

bool UsesSuperKMeans(VectorMetric metric, size_t n, uint32_t k, uint32_t d,
                     ClusteringAlgo algo = ClusteringAlgo::Auto);

TrackedVector<float> TrainPcaRotation(const float* data, size_t n, uint32_t d);

void ApplyRotation(const float* rotation, size_t d, size_t n, const float* in,
                   float* out);

void ApplyRotationTransposed(const float* rotation, size_t d, size_t n,
                             const float* in, float* out);

void RotateVector(const float* rotation, const float* in, float* out,
                  uint32_t d);

TrackedVector<float> TrainCentroids(VectorMetric metric, const float* data,
                                    size_t n, uint32_t k, uint32_t d,
                                    uint32_t seed, uint32_t niter = 8,
                                    uint32_t nredo = 1,
                                    ClusteringAlgo algo = ClusteringAlgo::Auto,
                                    const float* rotation = nullptr);

void AssignNearestGrouped(VectorMetric metric, std::span<const float> centroids,
                          size_t d, std::span<float> data,
                          std::span<size_t> ids, std::span<size_t> perm = {},
                          std::span<std::span<const float>> gathered = {});

}  // namespace irs
