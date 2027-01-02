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
#include <span>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/geo/float_box.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace irs::geo {

struct BoxPlace {
  uint64_t code;
  uint32_t block;
  uint32_t at;
};

template<size_t Axes>
using BoxBlocks = std::span<const FloatBox<Axes>* const>;

void OrderByPlace(std::span<BoxPlace> places, BoxBlocks<2> boxes,
                  duckdb::Allocator& allocator, Parallel parallel);

void OrderByPlace(std::span<BoxPlace> places, BoxBlocks<3> boxes,
                  duckdb::Allocator& allocator, Parallel parallel);

}  // namespace irs::geo
