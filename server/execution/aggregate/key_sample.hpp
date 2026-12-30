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
#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "server/execution/aggregate/group_counts.hpp"

namespace irs {

struct KeySample {
  static KeySample Of(duckdb::ClientContext& context,
                      std::span<const HashRunWindow> windows,
                      size_t windows_per_place, size_t top);

  double Groups() const;

  double places = 0;
  double rows = 0;
  double runs = 0;
  double keys = 0;
  double once = 0;
  double twice = 0;
  double bins = 0;
  double runs_of_top = 0;
  double rows_of_top = 0;
  double rows_of_table = 0;
};

}  // namespace irs
