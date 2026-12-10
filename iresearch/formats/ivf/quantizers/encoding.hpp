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

#include <cstdint>

namespace irs {

enum class OsqPacking : uint8_t {
  Planes,
  Nibbles,
  Bytes,
};

struct OsqParams {
  uint32_t d = 0;
  uint32_t bits = 0;
  OsqPacking packing = OsqPacking::Planes;
  uint32_t plane_bytes = 0;
  uint32_t half = 0;
  uint32_t code_bytes = 0;
  uint32_t record_size = 0;
  uint32_t iters = 0;
  double grid = 0.0;
  double lambda = 0.0;
  bool inner_product = false;
};

struct TqParams {
  uint32_t d = 0;
  uint32_t rd = 0;
  uint32_t bits_hi = 0;
  uint32_t bits_lo = 0;
  uint32_t m_hi = 0;
  uint32_t m1 = 0;
  uint32_t mix_rounds = 0;
  uint32_t code1_bytes = 0;
  uint32_t record_size = 0;
  bool l2 = false;
};

struct PqParams {
  uint32_t d = 0;
  uint32_t m = 0;
  uint32_t dsub = 0;
  uint32_t ksub = 0;
  uint32_t code_size = 0;
  uint32_t record_size = 0;
  bool l2 = false;
};

}  // namespace irs
