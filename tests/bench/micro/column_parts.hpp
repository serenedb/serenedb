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
#include <magic_enum/magic_enum.hpp>
#include <string>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/reader.hpp"

namespace sdb::bench {

inline std::string PartName(const irs::codecs::ColumnSegment& part) {
  std::string name{magic_enum::enum_name(part.kind)};
  if (part.size != 0 && part.function.describe) {
    name += ' ';
    part.function.describe(part, name);
  }
  return name;
}

inline std::string PartName(const irs::ColumnReader& column, size_t block,
                            irs::ReadContext& ctx) {
  return PartName(*column.OpenSegment(block, ctx));
}

}  // namespace sdb::bench
