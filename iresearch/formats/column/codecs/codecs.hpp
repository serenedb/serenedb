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

#include <memory>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/codecs/row_collector.hpp"
#include "iresearch/types/logical_type.hpp"

namespace irs::codecs {

const Codec* ConstantCodec(duckdb::PhysicalType physical) noexcept;
const Codec* PlainCodec(duckdb::PhysicalType physical) noexcept;
const Codec* NumbersCodec(duckdb::PhysicalType physical) noexcept;
const Codec* WideNumbersCodec(duckdb::PhysicalType physical) noexcept;
const Codec* TextsCodec(duckdb::PhysicalType physical) noexcept;
const Codec* NullsCodec(duckdb::PhysicalType physical) noexcept;

std::unique_ptr<RowCollector> CollectNumbers(const duckdb::LogicalType& type,
                                             bool has_sum);
std::unique_ptr<RowCollector> CollectWideNumbers(
  const duckdb::LogicalType& type, bool has_sum);
std::unique_ptr<RowCollector> CollectTexts(const duckdb::LogicalType& type);

}  // namespace irs::codecs
