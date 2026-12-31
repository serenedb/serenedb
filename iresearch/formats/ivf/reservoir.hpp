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

#include <absl/random/distributions.h>
#include <absl/random/internal/pcg_engine.h>

#include <cstddef>
#include <cstdint>
#include <utility>

#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs {

class VectorReservoir {
 public:
  VectorReservoir(uint64_t cap, size_t d, uint64_t seed)
    : _rng{seed}, _cap{cap}, _d{d} {}

  void Reserve(uint64_t rows) { _rows.reserve(rows * _d); }

  float* Next() {
    auto slot = _seen++;
    if (slot < _cap) {
      _rows.resize(_rows.size() + _d);
    } else {
      slot = absl::Uniform<uint64_t>(_rng, 0, _seen);
      if (slot >= _cap) {
        return nullptr;
      }
    }
    return _rows.data() + slot * _d;
  }

  uint64_t Seen() const noexcept { return _seen; }

  ScratchVector<float> Take() noexcept {
    _seen = 0;
    return std::exchange(_rows, {});
  }

 private:
  absl::random_internal::pcg32_oneseq_engine _rng;
  uint64_t _cap;
  size_t _d;
  uint64_t _seen = 0;
  ScratchVector<float> _rows;
};

}  // namespace irs
