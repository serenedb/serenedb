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

#include "iresearch/formats/column/codecs/part_writer.hpp"

#include <memory>

#include "iresearch/formats/column/codecs/codecs.hpp"

namespace irs::codecs {

WrittenPart WritePart(const PartRows& part, Encoder& encoder,
                      std::unique_ptr<encoding::PiecePool>& pool) {
  encoder.bytes.clear();
  const auto physical = part.type.InternalType();
  if (physical == duckdb::PhysicalType::BIT) {
    return WriteNulls(part, encoder);
  }
  if (part.rows.count == 0) {
    return {Kind::Constant, duckdb::BaseStatistics::CreateEmpty(part.type)};
  }
  return physical == duckdb::PhysicalType::VARCHAR
           ? WriteTexts(part, encoder, pool)
           : WriteNumbers(part, encoder);
}

}  // namespace irs::codecs
