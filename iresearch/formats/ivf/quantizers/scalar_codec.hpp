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
#include "iresearch/utils/memory/tracked.hpp"

namespace irs::quantizers {

struct ScalarCodec {
  ScalarCodec(uint32_t d, VectorQuantization quant);

  uint32_t d;
  VectorQuantization quant;
  uint32_t code_size;
  TrackedVector<float> trained;
};

void EncodeScalar(const ScalarCodec& sq, const float* x, uint8_t* codes,
                  size_t n);

void DecodeScalar(const ScalarCodec& sq, const uint8_t* code, float* x);

struct ScalarRows {
  const uint8_t* base;
  size_t stride;
  const uint32_t* ids = nullptr;
};

struct ScalarWeights {
  TrackedVector<float> a;
  TrackedVector<float> b;
  TrackedVector<int8_t> uq;
  size_t d = 0;
  float bias = 0;
  float uniform_sq = 0;
  float int_dot_scale = 0;
  float int_sum_scale = 0;
  VectorQuantization quant = VectorQuantization::None;
  bool l2 = false;
};

inline bool IntIp(const ScalarWeights& w) noexcept { return !w.uq.empty(); }

void TrainScalar(const ScalarCodec& sq, const float* query, bool l2,
                 bool integer, ScalarWeights& w);

void ScoreScalar(std::span<const ScalarWeights* const> queries,
                 const ScalarRows& rows, size_t n, float* out,
                 size_t stride) noexcept;

}  // namespace irs::quantizers
