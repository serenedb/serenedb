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
#include <iresearch/common/constants.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/index/field_groups.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_prefixes.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/utils/byte_set.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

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
  uint64_t term_count = 0;
  uint64_t doc_count = 0;
  uint32_t width = 0;
  bstring min;
  bstring max;
  TermRecord record;
  uint32_t first_block = 0;
  uint32_t first_entry = 0;
  uint32_t first_record = 0;
  uint32_t last_block = 0;
  uint32_t last_entry = 0;
  std::string fsst_table;
  std::unique_ptr<DictTrie> index;
  TextHead text;
  std::vector<FieldHead> levels;
  bool single_valued = false;
};

inline uint32_t OrdinalsOf(const FieldHead& head) noexcept {
  return head.term_count == 1 ? 0
                              : 1 + static_cast<uint32_t>(head.levels.size());
}

struct SpanningBlock {
  uint32_t block;
  uint32_t extra;
};

struct TermsMeta {
  uint32_t blocks = 0;
  uint64_t first_page = 0;
  std::vector<SpanningBlock> spans;
  uint64_t blocks_end = 0;
  FieldGroupsMeta fields;
  uint32_t ordinal_bytes = 1;
};

struct HeadGroup {
  uint32_t ordinal = 0;
  std::vector<FieldHead> heads;
};

FieldGroupsMeta WriteHeads(duckdb::MemoryStream& out,
                           std::span<const FieldHead> heads);

HeadGroup ReadHeads(duckdb::BinaryDeserializer& in,
                    duckdb::InputFileReader& stream);

void WriteTerms(duckdb::BinarySerializer& out, const TermsMeta& terms);

TermsMeta ReadTerms(duckdb::BinaryDeserializer& in, uint64_t data_size);

}  // namespace irs::term_dict
