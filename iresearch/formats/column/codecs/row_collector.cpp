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

#include "iresearch/formats/column/codecs/row_collector.hpp"

#include <memory>

#include "iresearch/formats/column/codecs/codecs.hpp"

namespace irs::codecs {

std::unique_ptr<RowCollector> CollectorOf(const duckdb::LogicalType& type,
                                          bool has_sum) {
  if (type.InternalType() == duckdb::PhysicalType::VARCHAR) {
    return CollectTexts(type);
  }
  auto numbers = CollectNumbers(type, has_sum);
  return numbers ? std::move(numbers) : CollectWideNumbers(type, has_sum);
}

}  // namespace irs::codecs
