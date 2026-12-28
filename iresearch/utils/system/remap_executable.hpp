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
#include <stop_token>
#include <string>

#include "iresearch/utils/system/start_table.hpp"

namespace irs {

struct ExecutableRemap {
  size_t moved = 0;
  std::string stopped;
};

ExecutableRemap RemapExecutable(bool remap_text, const StartTable& table = {},
                                std::stop_token stop = {});

bool SetAllocatorBackgroundThreads(bool enabled);

}  // namespace irs
