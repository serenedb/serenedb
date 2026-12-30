////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2024-2026 Teague Sterling
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb-markdown/LICENSE
///
/// Copyright holder is Teague Sterling
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <string>
#include <vector>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "server/formats/copy/rows_writer.hpp"
#include "server/formats/rows/writer.hpp"
#include "server/formats/values/text.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/scalar/markdown/block_functions.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Markdown Copy Bind Data
//===--------------------------------------------------------------------===//

struct WriteMarkdownBindData final : public CopyRowsBindData {
  // Mode (explicit, no auto-detect)
  enum class MarkdownMode {
    TABLE,
    DOCUMENT,
    BLOCKS,
  };
  MarkdownMode markdown_mode = MarkdownMode::TABLE;

  // Table mode options
  bool header = true;
  bool escape_pipes = true;
  bool escape_newlines = true;

  // Common options
  std::string null_value;
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;
  std::optional<int64_t> compression_level;

  // Document mode options (mirror reader)
  std::string frontmatter;  // Raw YAML or empty
  std::string content_column = "content";
  std::string title_column = "title";
  std::string level_column = "level";
  int32_t blank_lines = 1;

  // Blocks mode column names (configurable) - uses md_block naming
  std::string kind_column = "kind";
  std::string element_type_column = "element_type";
  std::string encoding_column = "encoding";
  std::string attributes_column = "attributes";

  // Resolved schema info
  idx_t level_col_idx = DConstants::INVALID_INDEX;
  idx_t title_col_idx = DConstants::INVALID_INDEX;
  idx_t content_col_idx = DConstants::INVALID_INDEX;
  // Blocks mode column indices
  idx_t kind_col_idx = DConstants::INVALID_INDEX;
  idx_t element_type_col_idx = DConstants::INVALID_INDEX;
  idx_t encoding_col_idx = DConstants::INVALID_INDEX;
  idx_t attributes_col_idx = DConstants::INVALID_INDEX;
  std::vector<std::string> alignments;  // Per-column alignment for table mode
  std::vector<std::string> column_names;
  std::vector<LogicalType> column_types;

  std::unique_ptr<CopyRowsEncoder> MakeEncoder(
    ClientContext& context) const final;
  void WriteHeader(ClientContext& context, message::Buffer& out) const final;
  FileCompressionType Compression() const final { return compression; }
  std::optional<int64_t> CompressionLevel() const final {
    return compression_level;
  }
  bool WholeDocument() const final {
    return markdown_mode == MarkdownMode::BLOCKS;
  }
};

//===--------------------------------------------------------------------===//
// Markdown Copy Local State
//===--------------------------------------------------------------------===//

struct WriteMarkdownLocalState {
  //! Blocks mode: the elements seen so far, rendered as ONE list when the
  //! encoder finishes. Not rendered per row: a block absorbs the inline run
  //! that follows it, and a row-at-a-time renderer has already emitted the
  //! block's trailing newlines before it can see whether inlines follow.
  //! Accumulating across chunks also keeps a run intact when it spans two
  //! DataChunks.
  irs::TrackedVector<MdBlockView> blocks;
  ArenaAllocator block_arena{Allocator::DefaultAllocator()};
  LogicalType block_type;
  ByteSet cell_specials;
  std::vector<ValueTextSource> cell_sources;
  std::vector<UnifiedVectorFormat> cell_data;
  std::vector<ValueTextColumn> cell_values;
  std::vector<TextStringCell> cell_texts;
  ArenaAllocator cell_arena{Allocator::DefaultAllocator()};
  std::vector<TextColumn> cell_columns;
  TextRows rows;
  std::string escaped_null;
  std::shared_ptr<const TimestampTzZone> zone;
};

//===--------------------------------------------------------------------===//
// Markdown Copy Functions
//===--------------------------------------------------------------------===//

class MarkdownCopyFunction {
 public:
  //! Register the markdown copy function
  static void Register(BuiltinFunctions& loader);

  //! Bind function - parse options and set up schema info
  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, CopyFunctionBindInput& input,
    const std::vector<Identifier>& names,
    const std::vector<LogicalType>& sql_types);

  //! Table and document rows are written in parallel unless their order is
  //! kept; blocks keep their order
  static CopyFunctionExecutionMode ExecutionMode(bool preserve_insertion_order,
                                                 bool supports_batch_index,
                                                 const FunctionData& bind_data);

  //! Copy options registration
  static void CopyOptions(ClientContext& context, CopyOptionsInput& input);

  //===--------------------------------------------------------------------===//
  // Table Mode Helpers
  //===--------------------------------------------------------------------===//

  //! Detect alignment based on column type
  static std::string DetectAlignment(const LogicalType& type);

  //! Render the header row and the separator row with alignment indicators
  static std::string RenderTableHeader(const WriteMarkdownBindData& bind_data);

  static void AppendTableRows(WriteMarkdownLocalState& lstate, idx_t count,
                              message::Buffer& out);

  static void InitializeLocalState(const WriteMarkdownBindData& bind_data,
                                   WriteMarkdownLocalState& lstate);

  static void RenderChunk(const WriteMarkdownBindData& bind_data,
                          WriteMarkdownLocalState& lstate, DataChunk& input,
                          message::Buffer& out);

  static void RenderBlocks(WriteMarkdownLocalState& lstate,
                           message::Buffer& out);

  //===--------------------------------------------------------------------===//
  // Document Mode Helpers
  //===--------------------------------------------------------------------===//

  //! Render frontmatter YAML block
  static std::string RenderFrontmatter(const WriteMarkdownBindData& bind_data);

  //! Render a section heading and content
  static void WriteSection(message::Writer& writer, int32_t level,
                           std::string_view title, std::string_view content,
                           const WriteMarkdownBindData& bind_data);
};

}  // namespace duckdb
