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
#include "iresearch/utils/tracked.hpp"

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

enum class ScalarLevel : uint8_t {
  Scalar,
  Lanes8,
  Lanes16,
};

struct ScalarRows {
  const uint8_t* base;
  size_t stride;
  const uint32_t* ids = nullptr;
};

class ScalarDistance {
 public:
  ScalarDistance(const ScalarCodec& sq, bool l2);

  void SetQuery(const float* query);

  void Score(const ScalarRows& rows, size_t n, float* out) const;

 private:
  const ScalarCodec& _sq;
  const float* _query = nullptr;
  TrackedVector<float> _query_adjusted;
  float _scale = 0;
  float _bias = 0;
  ScalarLevel _level;
  bool _l2;
};

struct Sq8Weights {
  TrackedVector<float> a;
  TrackedVector<float> b;
  float bias = 0;
  float uniform_sq = 0;
  size_t d = 0;
  bool l2 = false;
  TrackedVector<int8_t> uq;
  float int_dot_scale = 0;
  float int_sum_scale = 0;
  float int_bias = 0;
};

inline bool IntIp(const Sq8Weights& w) noexcept {
  return !w.l2 && !w.uq.empty();
}

inline bool UniformL2(const Sq8Weights& w) noexcept {
  return w.l2 && w.b.empty();
}

void TrainSq8(const ScalarCodec& sq, const float* query, bool l2, bool integer,
              Sq8Weights& w);

using Sq8FourFn = void (*)(const Sq8Weights& w, const uint8_t* const* codes,
                           float* out) noexcept;

Sq8FourFn Sq8FourKernel(const Sq8Weights& w) noexcept;

template<typename GetCode>
void ScoreSq8(const Sq8Weights& w, GetCode&& get_code, size_t n, float* out) {
  const Sq8FourFn score_four = Sq8FourKernel(w);
  const size_t d = w.d;
  constexpr size_t kLookahead = 8;
  constexpr size_t kPrefetchBytes = 128;
  const size_t prefetch_bytes = d < kPrefetchBytes ? d : kPrefetchBytes;
  const auto prefetch = [&](size_t j) {
    if (j < n) {
      const auto* p = reinterpret_cast<const uint8_t*>(get_code(j));
      for (size_t off = 0; off < prefetch_bytes; off += 64) {
        __builtin_prefetch(p + off, 0, 1);
      }
    }
  };
  for (size_t j = 0; j < kLookahead && j < n; j++) {
    prefetch(j);
  }
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    for (size_t j = i + kLookahead; j < i + kLookahead + 4; j++) {
      prefetch(j);
    }
    const uint8_t* codes[4] = {
      reinterpret_cast<const uint8_t*>(get_code(i)),
      reinterpret_cast<const uint8_t*>(get_code(i + 1)),
      reinterpret_cast<const uint8_t*>(get_code(i + 2)),
      reinterpret_cast<const uint8_t*>(get_code(i + 3))};
    score_four(w, codes, out + i);
  }
  if (i < n) {
    const auto* first = reinterpret_cast<const uint8_t*>(get_code(i));
    const uint8_t* codes[4] = {first, first, first, first};
    for (size_t k = 1; i + k < n; k++) {
      codes[k] = reinterpret_cast<const uint8_t*>(get_code(i + k));
    }
    float tail[4];
    score_four(w, codes, tail);
    for (size_t k = 0; i + k < n; k++) {
      out[i + k] = tail[k];
    }
  }
}

}  // namespace irs::quantizers
