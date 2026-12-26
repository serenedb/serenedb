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

#include <absl/base/attributes.h>

#include <span>
#include <string_view>

#include "iresearch/common/json_document.hpp"
#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {

struct MdBlockAttributes {
  const std::pair<std::string_view, std::string_view>* entries = nullptr;
  idx_t count = 0;
};

struct MdBlockView {
  bool valid = false;
  std::string_view kind;
  std::string_view element_type;
  std::string_view content;
  std::string_view encoding;
  int32_t level = 0;
  bool has_level = false;
  MdBlockAttributes attributes;
};

using MdBlockSpan = std::span<const MdBlockView>;

template<typename EMIT>
void ForEachMdBlockAttribute(const RecursiveUnifiedVectorFormat& map, idx_t row,
                             EMIT&& emit) {
  const auto map_idx = map.unified.sel->get_index(row);
  if (!map.unified.validity.RowIsValid(map_idx)) {
    return;
  }
  const auto entry =
    UnifiedVectorFormat::GetData<list_entry_t>(map.unified)[map_idx];
  auto& keys = map.children[0].children[0].unified;
  auto& values = map.children[0].children[1].unified;
  for (idx_t i = entry.offset; i < entry.offset + entry.length; i++) {
    const auto key_idx = keys.sel->get_index(i);
    const auto value_idx = values.sel->get_index(i);
    if (keys.validity.RowIsValid(key_idx) &&
        values.validity.RowIsValid(value_idx)) {
      const auto& key = UnifiedVectorFormat::GetData<string_t>(keys)[key_idx];
      const auto& value =
        UnifiedVectorFormat::GetData<string_t>(values)[value_idx];
      emit(std::string_view(key.GetData(), key.GetSize()),
           std::string_view(value.GetData(), value.GetSize()));
    }
  }
}

class MdBlockReader {
 public:
  MdBlockReader(const Vector& blocks, idx_t count);

  const MdBlockView& operator[](idx_t row) const { return views[row]; }
  MdBlockSpan Range(idx_t offset, idx_t length) const {
    return MdBlockSpan(views.data() + offset, length);
  }

 private:
  std::vector<MdBlockView> views;
  std::vector<std::pair<std::string_view, std::string_view>> attributes;
};

class MdBlockLists {
 public:
  explicit MdBlockLists(const Vector& lists);

  bool Valid(idx_t row) const {
    return format.validity.RowIsValid(format.sel->get_index(row));
  }
  MdBlockSpan Blocks(idx_t row) const {
    const auto& entry = UnifiedVectorFormat::GetData<list_entry_t>(
      format)[format.sel->get_index(row)];
    return blocks.Range(entry.offset, entry.length);
  }

 private:
  UnifiedVectorFormat format;
  MdBlockReader blocks;
};

/**
 * @brief Duck Block conversion functions for converting md_block types to
 * Markdown
 *
 * This class provides functions for:
 * - Converting a single md_block to Markdown (md_block_to_md)
 * - Converting a list of md_blocks to Markdown (md_blocks_to_md)
 * - Converting md_blocks to sections format (md_blocks_to_sections)
 *
 * Duck block type (from md_block_utils):
 *   STRUCT(kind, element_type, content, level, encoding, attributes,
 * element_order)
 *
 * These functions enable round-trip document processing:
 *   read_markdown_blocks() -> manipulate -> md_blocks_to_md()
 */
class MdBlockFunctions {
 public:
  /**
   * @brief Register all md_block functions with DuckDB
   */
  static void Register(BuiltinFunctions& loader);

  /**
   * @brief Render a single md_block to Markdown
   *
   * @param out The string the Markdown is appended to
   * @param kind 'block' or 'inline'
   * @param element_type The type (heading, paragraph, bold, link, etc.)
   * @param content The element content
   * @param level The level (heading level via attribute, or nesting depth)
   * @param encoding The content encoding (text, json, yaml, html, xml)
   * @param attributes The element attributes
   */
  static void RenderMdBlockToMarkdown(std::string& out, JSONTreeParser& parser,
                                      std::string_view kind,
                                      std::string_view element_type,
                                      std::string_view content, int32_t level,
                                      std::string_view encoding,
                                      const MdBlockAttributes& attributes);

  /**
   * @brief Render a list of md_blocks to Markdown string
   *
   * @param blocks The md_blocks of one document
   * @return The concatenated Markdown string
   */
  static std::string RenderMdBlocksToMarkdown(JSONTreeParser& parser,
                                              MdBlockSpan blocks);
  static void RenderMdBlockLists(const Vector& lists, Vector& result,
                                 idx_t count);

  /**
   * @brief Look up a key in a md_block's attributes, or "" when absent
   */
  static std::string_view GetAttribute(const MdBlockAttributes& attributes
                                         ABSL_ATTRIBUTE_LIFETIME_BOUND,
                                       std::string_view key);

 private:
  static void RegisterMdBlockToMdFunction(BuiltinFunctions& loader);
  static void RegisterMdBlocksToMdFunction(BuiltinFunctions& loader);
  static void RegisterMdBlocksToSectionsFunction(BuiltinFunctions& loader);

  // Render block-level element to markdown
  static void RenderBlockElementToMarkdown(
    std::string& out, JSONTreeParser& parser, std::string_view element_type,
    std::string_view content, int32_t level, std::string_view encoding,
    const MdBlockAttributes& attributes);

  // Render inline element to markdown
  static void RenderInlineElementToMarkdown(
    std::string& out, std::string_view element_type, std::string_view content,
    const MdBlockAttributes& attributes);

  // Helper to parse JSON list items
  static std::vector<std::string> ParseJsonListItems(const JSONNode* root);

  // Helper to parse JSON table
  static void ParseJsonTable(const JSONNode* root,
                             std::vector<std::string>& headers,
                             std::vector<std::vector<std::string>>& rows);

  // Check if content looks like Pandoc table format
  static bool IsPandocTableFormat(const JSONNode* root);

  // Parse Pandoc table format into headers and rows
  static void ParsePandocTable(const JSONNode* root,
                               std::vector<std::string>& headers,
                               std::vector<std::vector<std::string>>& rows);
};

namespace markdown_utils {

struct MarkdownBlock;

std::string RenderInlinesToMarkdown(JSONTreeParser& parser,
                                    const std::vector<MarkdownBlock>& inlines);

}  // namespace markdown_utils
}  // namespace duckdb
