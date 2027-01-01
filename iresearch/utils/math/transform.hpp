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

#include "iresearch/utils/interrupt_budget.hpp"

namespace irs::limbs {

class Transform {
 public:
  explicit Transform(size_t limbs);

  size_t Work() const { return _primes * _points; }
  size_t Room() const;

  void Multiply(uint64_t* out, std::span<const uint64_t> left,
                std::span<const uint64_t> right, std::span<uint64_t> room,
                InterruptBudget& budget) const;

 private:
  size_t _points;
  size_t _primes;
};

}  // namespace irs::limbs
