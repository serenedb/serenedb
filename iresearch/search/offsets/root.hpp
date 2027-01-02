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

#include <compare>
#include <cstdint>
#include <memory>
#include <span>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::offsets {

struct Range {
  uint32_t start;
  uint32_t end;

  auto operator<=>(const Range&) const noexcept = default;
};

struct Root {
  using ptr = std::unique_ptr<Root>;

  virtual ~Root() = default;

  virtual uint32_t Run(doc_id_t doc, std::span<Range> out) = 0;
};

}  // namespace irs::offsets
