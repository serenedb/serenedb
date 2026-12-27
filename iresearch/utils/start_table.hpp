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

inline constexpr uintptr_t kStartBlock = 128 << 10;

struct StartTable {
  uint16_t code_begin;
  uint16_t code_end;
  uint16_t common_count;
  uint16_t count;
  uint16_t blocks[1020];
};

}  // namespace irs

extern "C" {

extern irs::StartTable SdbStartTable;
extern const char __executable_start[];

}  // extern "C"
