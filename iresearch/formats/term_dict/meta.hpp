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

#include <array>
#include <cstdint>
#include <string>
#include <vector>

#include "iresearch/formats/term_dict/format.hpp"
#include "iresearch/formats/term_dict/prefixes.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/io/cache/input_file_reader.hpp"
#include "iresearch/utils/bits/byte_set.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::term_dict {

struct TextHead {
  uint64_t total_freq = 0;
  field_id norm = field_limits::invalid();
  bool has_score_bounds = false;
};

struct DictTrie {
  PrefixTrie trie;
  std::vector<uint64_t> masks;
  ByteSet held{
    .words = {~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}, ~uint64_t{0}}};
  ByteSet masked;
  std::array<uint8_t, 256> bits{};
};

struct FieldHead {
  field_id id = field_limits::invalid();
  DictLayout layout = DictLayout::String;
  DictMember member = DictMember::Strings;
  IndexFeatures features = IndexFeatures::None;
  bool single_valued = false;
  uint32_t width = 0;
  uint64_t term_count = 0;
  uint64_t doc_count = 0;
  bstring min;
  bstring max;
  TermRecord record;
  uint32_t first_block = 0;
  uint32_t first_entry = 0;
  uint32_t first_record = 0;
  uint32_t last_block = 0;
  uint32_t last_entry = 0;
  std::string fsst_table;
  DictTrie index;
  TextHead text;
  std::vector<FieldHead> levels;
};

struct SpanningBlock {
  uint32_t block;
  uint32_t extra;
};

struct TermsMeta {
  uint32_t blocks = 0;
  uint32_t ordinal_bytes = 1;
  uint64_t first_page = 0;
  TrackedVector<SpanningBlock> spans;
  uint64_t blocks_end = 0;
  std::vector<FieldHead> fields;
};

void WriteTerms(duckdb::BinarySerializer& out, const TermsMeta& terms);

TermsMeta ReadTerms(duckdb::BinaryDeserializer& in,
                    duckdb::InputFileReader& stream, uint64_t data_size);

}  // namespace irs::term_dict
