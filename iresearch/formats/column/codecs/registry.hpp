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

#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/types.hpp>

#include "iresearch/formats/column/codecs/compression_function.hpp"

namespace irs::codecs {

const Codec* GetCodec(duckdb::CompressionType type,
                      duckdb::PhysicalType physical);

bool Writes(duckdb::CompressionType type,
            duckdb::PhysicalType physical) noexcept;

uint8_t MaxLevel(duckdb::CompressionType type) noexcept;

}  // namespace irs::codecs
