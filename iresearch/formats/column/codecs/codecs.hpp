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

#include <optional>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/codecs/part_writer.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"

namespace irs::codecs {

const Codec* ConstantCodec(duckdb::PhysicalType physical) noexcept;
const Codec* PlainCodec(duckdb::PhysicalType physical) noexcept;
const Codec* NumbersCodec(duckdb::PhysicalType physical) noexcept;
const Codec* WideNumbersCodec(duckdb::PhysicalType physical) noexcept;
const Codec* TextsCodec(duckdb::PhysicalType physical) noexcept;
const Codec* NullsCodec(duckdb::PhysicalType physical) noexcept;

std::optional<WrittenPart> WriteConstant(const PartRows& part,
                                         encoding::Buffer& out);
WrittenPart WriteNumbers(const PartRows& part, Encoder& encoder);
WrittenPart WriteWideNumbers(const PartRows& part, Encoder& encoder);
WrittenPart WriteTexts(const PartRows& part, Encoder& encoder,
                       encoding::PiecePool& pool);
WrittenPart WriteNulls(const PartRows& part, Encoder& encoder);

}  // namespace irs::codecs
