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

#include <absl/container/btree_map.h>

#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/main/error_manager.hpp"
#include "iresearch/markdown/markdown_utils.hpp"
#include "iresearch/markdown/md_block_vocabulary.hpp"

namespace duckdb {
namespace markdown_writer {

inline void WriteNull(Vector& vector, idx_t row) {
  FlatVector::ValidityMutable(vector).SetInvalid(row);
}

inline void WriteString(Vector& vector, idx_t row, std::string_view value) {
  FlatVector::GetDataMutable<string_t>(vector)[row] =
    StringVector::AddString(vector, value.data(), value.size());
}

inline void WriteCheckedString(Vector& vector, idx_t row,
                               std::string_view value) {
  if (!Value::StringIsValid(value.data(), value.size())) {
    throw ErrorManager::InvalidUnicodeError(value, "value construction");
  }
  WriteString(vector, row, value);
}

inline void WriteOptionalString(Vector& vector, idx_t row,
                                std::string_view value) {
  if (value.empty()) {
    WriteNull(vector, row);
    return;
  }
  WriteString(vector, row, value);
}

template<typename T>
inline void WriteNumber(Vector& vector, idx_t row, T value) {
  FlatVector::GetDataMutable<T>(vector)[row] = value;
}

inline idx_t WriteList(Vector& list, idx_t row, idx_t length) {
  const auto offset = ListVector::GetListSize(list);
  ListVector::Reserve(list, offset + length);
  FlatVector::GetDataMutable<list_entry_t>(list)[row] =
    list_entry_t(offset, length);
  ListVector::SetListSize(list, offset + length);
  return offset;
}

inline void WriteStringList(Vector& list, idx_t row,
                            std::span<const std::string> values) {
  const auto offset = WriteList(list, row, values.size());
  auto& child = ListVector::GetChildMutable(list);
  for (idx_t i = 0; i < values.size(); i++) {
    WriteString(child, offset + i, values[i]);
  }
}

inline void WriteStringMap(
  Vector& map, idx_t row,
  const absl::btree_map<std::string, std::string>& fields) {
  const auto offset = WriteList(map, row, fields.size());
  auto& entry = ListVector::GetChildMutable(map);
  auto& keys = StructVector::GetEntries(entry)[0];
  auto& values = StructVector::GetEntries(entry)[1];
  idx_t i = offset;
  for (const auto& field : fields) {
    WriteString(keys, i, field.first);
    WriteString(values, i, field.second);
    i++;
  }
}

inline void WriteBlockField(Vector& target, idx_t row,
                            const markdown_utils::MarkdownBlock& block,
                            idx_t field) {
  switch (field) {
    case MdBlockVocabulary::KIND_IDX:
      WriteString(target, row, block.kind);
      break;
    case MdBlockVocabulary::ELEMENT_TYPE_IDX:
      WriteString(target, row, block.block_type);
      break;
    case MdBlockVocabulary::CONTENT_IDX:
      WriteOptionalString(target, row, block.content);
      break;
    case MdBlockVocabulary::LEVEL_IDX:
      WriteNumber(target, row, block.level);
      break;
    case MdBlockVocabulary::ENCODING_IDX:
      WriteString(target, row, block.encoding);
      break;
    case MdBlockVocabulary::ATTRIBUTES_IDX:
      WriteStringMap(target, row, block.attributes);
      break;
    default:
      WriteNumber(target, row, block.block_order);
      break;
  }
}

inline LogicalType StatsType() {
  return LogicalType::STRUCT({{"word_count", LogicalType::BIGINT},
                              {"char_count", LogicalType::BIGINT},
                              {"line_count", LogicalType::BIGINT},
                              {"heading_count", LogicalType::BIGINT},
                              {"code_block_count", LogicalType::BIGINT},
                              {"link_count", LogicalType::BIGINT},
                              {"reading_time_minutes", LogicalType::DOUBLE}});
}

inline LogicalType WikilinkType() {
  return LogicalType::STRUCT({{"target", LogicalType::VARCHAR},
                              {"alias", LogicalType::VARCHAR},
                              {"anchor", LogicalType::VARCHAR},
                              {"is_embed", LogicalType::BOOLEAN},
                              {"line_number", LogicalType::BIGINT}});
}

inline LogicalType TagType() {
  return LogicalType::STRUCT(
    {{"tag", LogicalType::VARCHAR}, {"line_number", LogicalType::BIGINT}});
}

inline void WriteStats(Vector& result, idx_t row,
                       const markdown_utils::MarkdownStats& stats) {
  WriteNumber(StructVector::GetEntries(result)[0], row,
              static_cast<int64_t>(stats.word_count));
  WriteNumber(StructVector::GetEntries(result)[1], row,
              static_cast<int64_t>(stats.char_count));
  WriteNumber(StructVector::GetEntries(result)[2], row,
              static_cast<int64_t>(stats.line_count));
  WriteNumber(StructVector::GetEntries(result)[3], row,
              static_cast<int64_t>(stats.heading_count));
  WriteNumber(StructVector::GetEntries(result)[4], row,
              static_cast<int64_t>(stats.code_block_count));
  WriteNumber(StructVector::GetEntries(result)[5], row,
              static_cast<int64_t>(stats.link_count));
  WriteNumber(StructVector::GetEntries(result)[6], row,
              stats.reading_time_minutes);
}

inline void WriteWikilink(Vector& entry, idx_t row,
                          const markdown_utils::MarkdownWikilink& wikilink) {
  WriteString(StructVector::GetEntries(entry)[0], row, wikilink.target);
  WriteOptionalString(StructVector::GetEntries(entry)[1], row, wikilink.alias);
  WriteOptionalString(StructVector::GetEntries(entry)[2], row, wikilink.anchor);
  WriteNumber(StructVector::GetEntries(entry)[3], row, wikilink.is_embed);
  WriteNumber(StructVector::GetEntries(entry)[4], row,
              static_cast<int64_t>(wikilink.line_number));
}

inline void WriteTag(Vector& entry, idx_t row,
                     const markdown_utils::MarkdownTag& tag) {
  WriteString(StructVector::GetEntries(entry)[0], row, tag.tag);
  WriteNumber(StructVector::GetEntries(entry)[1], row,
              static_cast<int64_t>(tag.line_number));
}

template<typename T, typename WRITE>
inline void WriteStructList(Vector& list, idx_t row,
                            const irs::TrackedVector<T>& items, WRITE&& write) {
  const auto offset = WriteList(list, row, items.size());
  auto& entry = ListVector::GetChildMutable(list);
  for (idx_t i = 0; i < items.size(); i++) {
    write(entry, offset + i, items[i]);
  }
}

template<typename EXTRACT, typename WRITE>
inline void ExecuteListExtraction(DataChunk& args, Vector& result,
                                  EXTRACT&& extract, WRITE&& write) {
  const auto count = args.size();
  UnifiedVectorFormat input;
  args.data[0].ToUnifiedFormat(input);
  const auto inputs = UnifiedVectorFormat::GetData<string_t>(input);
  result.SetVectorType(VectorType::FLAT_VECTOR);
  for (idx_t row = 0; row < count; row++) {
    const auto idx = input.sel->get_index(row);
    if (!input.validity.RowIsValid(idx)) {
      WriteNull(result, row);
      continue;
    }
    const auto items = extract(
      std::string_view(inputs[idx].GetData(), inputs[idx].GetSize()), row);
    if (!items) {
      WriteNull(result, row);
      continue;
    }
    WriteStructList(result, row, *items, write);
  }
}

}  // namespace markdown_writer
}  // namespace duckdb
