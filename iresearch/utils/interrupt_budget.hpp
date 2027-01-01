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

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

class InterruptBudget {
 public:
  explicit InterruptBudget(duckdb::ClientContext* context) noexcept
    : _context{context} {}

  IRS_FORCE_INLINE void Spend(size_t units) {
    _spent += units;
    if (_spent >= kUnitsPerCheck) [[unlikely]] {
      _spent = 0;
      if (_context) {
        _context->InterruptCheck();
      }
    }
  }

 private:
  static constexpr size_t kUnitsPerCheck = size_t{1} << 21;

  duckdb::ClientContext* _context;
  size_t _spent = 0;
};

}  // namespace irs
