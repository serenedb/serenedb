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
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <memory>
#include <vector>

#include "iresearch/formats/index/term_dict_head.hpp"
#include "iresearch/formats/index/term_dict_index.hpp"
#include "iresearch/formats/index/term_dict_root.hpp"

namespace irs::term_dict {

struct TermsMeta {
  uint32_t blocks = 0;
  uint64_t first_page = 0;
  std::vector<SpanningBlock> spans;
  uint64_t blocks_end = 0;
  std::vector<FieldHead> fields;
  uint32_t ordinal_bytes = 1;
  std::unique_ptr<const Separators> separators;
  std::vector<DictIndex> dicts;
  std::vector<BlockCopy> copies;
};

void WriteTerms(duckdb::BinarySerializer& out, const TermsMeta& terms);

TermsMeta ReadTerms(duckdb::BinaryDeserializer& in,
                    duckdb::InputFileReader& stream, uint64_t data_size);

}  // namespace irs::term_dict
