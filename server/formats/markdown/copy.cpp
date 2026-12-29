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

#include "server/formats/markdown/copy.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/markdown/document.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/function/scalar/markdown/block_functions.hpp"
#include "server/function/scalar/markdown/block_vocabulary.hpp"
#include "server/parser/info/copy.hpp"

namespace duckdb {

using Vocab = MdBlockVocabulary;

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

void MarkdownCopyFunction::Register(BuiltinFunctions& loader) {
  CopyFunction func("markdown");
  func.extension = "md";

  func.copy_to_bind = Bind;
  func.copy_options = CopyOptions;
  SetCopyRowsCallbacks(func);
  func.execution_mode = ExecutionMode;

  loader.AddFunction(func);
  func.SetName("md");
  loader.AddFunction(func);
}

//===--------------------------------------------------------------------===//
// Copy Options
//===--------------------------------------------------------------------===//

void MarkdownCopyFunction::CopyOptions(ClientContext& context,
                                       CopyOptionsInput& input) {
  // Core options
  input.options["markdown_mode"] = CopyOption(LogicalType::VARCHAR);
  input.options["null_value"] = CopyOption(LogicalType::VARCHAR);
  input.options["compression"] = CopyOption(LogicalType::VARCHAR);
  input.options["compression_level"] = CopyOption(LogicalType::BIGINT);

  // Table mode options
  input.options["header"] = CopyOption(LogicalType::BOOLEAN);
  input.options["escape_pipes"] = CopyOption(LogicalType::BOOLEAN);
  input.options["escape_newlines"] = CopyOption(LogicalType::BOOLEAN);

  // Document mode options
  input.options["frontmatter"] = CopyOption(LogicalType::VARCHAR);
  input.options["content_column"] = CopyOption(LogicalType::VARCHAR);
  input.options["title_column"] = CopyOption(LogicalType::VARCHAR);
  input.options["level_column"] = CopyOption(LogicalType::VARCHAR);
  input.options["blank_lines"] = CopyOption(LogicalType::INTEGER);

  // Blocks mode options (uses md_block naming)
  input.options["kind_column"] = CopyOption(LogicalType::VARCHAR);
  input.options["element_type_column"] = CopyOption(LogicalType::VARCHAR);
  input.options["encoding_column"] = CopyOption(LogicalType::VARCHAR);
  input.options["attributes_column"] = CopyOption(LogicalType::VARCHAR);
}

//===--------------------------------------------------------------------===//
// Bind
//===--------------------------------------------------------------------===//

std::unique_ptr<FunctionData> MarkdownCopyFunction::Bind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  auto result = std::make_unique<WriteMarkdownBindData>();
  auto& options = input.info.options;

  // Store schema info. Converted element-wise rather than assigned: on DuckDB
  // v2.0 `names` is a vector<Identifier>, and Identifier does not implicitly
  // convert to string -- deliberately, because it carries case-insensitive
  // comparison semantics that a silent conversion would discard.
  result->column_names.reserve(names.size());
  for (auto& name : names) {
    result->column_names.push_back(name.GetIdentifierName());
  }
  result->column_types = sql_types;
  auto compression = ParseCompressionOptions(options);
  result->compression = std::move(compression.file);
  result->compression_level = compression.level;

  // Parse options
  for (auto& option : options) {
    auto loption = absl::AsciiStrToLower(option.first.GetIdentifierName());
    auto& value = option.second;

    if (loption == "markdown_mode") {
      auto mode_str = absl::AsciiStrToLower(StringValue::Get(value[0]));
      if (mode_str == "table") {
        result->markdown_mode = WriteMarkdownBindData::MarkdownMode::TABLE;
      } else if (mode_str == "document") {
        result->markdown_mode = WriteMarkdownBindData::MarkdownMode::DOCUMENT;
      } else if (mode_str == "blocks" || mode_str == "md_block") {
        result->markdown_mode = WriteMarkdownBindData::MarkdownMode::BLOCKS;
      } else {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Invalid markdown_mode: '", mode_str,
                  "'. Expected 'table', 'document', 'blocks', or 'md_block'"));
      }
    } else if (loption == "null_value") {
      result->null_value = StringValue::Get(value[0]);
    } else if (loption == "header") {
      result->header = CopyOptionBool(value, option.first);
    } else if (loption == "escape_pipes") {
      result->escape_pipes = CopyOptionBool(value, option.first);
    } else if (loption == "escape_newlines") {
      result->escape_newlines = CopyOptionBool(value, option.first);
    } else if (loption == "frontmatter") {
      result->frontmatter = StringValue::Get(value[0]);
    } else if (loption == "content_column") {
      result->content_column = StringValue::Get(value[0]);
    } else if (loption == "title_column") {
      result->title_column = StringValue::Get(value[0]);
    } else if (loption == "level_column") {
      result->level_column = StringValue::Get(value[0]);
    } else if (loption == "blank_lines") {
      result->blank_lines = IntegerValue::Get(value[0]);
    } else if (loption == "kind_column") {
      result->kind_column = StringValue::Get(value[0]);
    } else if (loption == "element_type_column") {
      result->element_type_column = StringValue::Get(value[0]);
    } else if (loption == "encoding_column") {
      result->encoding_column = StringValue::Get(value[0]);
    } else if (loption == "attributes_column") {
      result->attributes_column = StringValue::Get(value[0]);
    }
  }

  AppendCompressionExtension(input.file_extension, result->compression);

  // For table mode, detect alignments
  if (result->markdown_mode == WriteMarkdownBindData::MarkdownMode::TABLE) {
    irs::containers::ReserveMore(result->alignments, sql_types.size());
    for (const auto& type : sql_types) {
      result->alignments.push_back(DetectAlignment(type));
    }
  }

  const auto find_column = [&](const std::string& column) {
    const auto found = FindListed(names, column);
    return found ? found.position : DConstants::INVALID_INDEX;
  };

  // For document mode, resolve column indices
  if (result->markdown_mode == WriteMarkdownBindData::MarkdownMode::DOCUMENT) {
    result->level_col_idx = find_column(result->level_column);
    result->title_col_idx = find_column(result->title_column);
    result->content_col_idx = find_column(result->content_column);

    // Validate required columns for document mode
    if (result->level_col_idx == DConstants::INVALID_INDEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Document mode requires a '",
                              result->level_column, "' column"));
    }
    if (result->title_col_idx == DConstants::INVALID_INDEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Document mode requires a '",
                              result->title_column, "' column"));
    }
    // content_column is optional - sections can have empty content
  }

  // For blocks mode, resolve column indices (uses md_block naming)
  if (result->markdown_mode == WriteMarkdownBindData::MarkdownMode::BLOCKS) {
    result->kind_col_idx = find_column(result->kind_column);
    result->element_type_col_idx = find_column(result->element_type_column);
    result->content_col_idx = find_column(result->content_column);
    result->level_col_idx = find_column(result->level_column);
    result->encoding_col_idx = find_column(result->encoding_column);
    result->attributes_col_idx = find_column(result->attributes_column);

    // Validate required columns for blocks mode
    if (result->element_type_col_idx == DConstants::INVALID_INDEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Blocks mode requires a '",
                              result->element_type_column, "' column"));
    }
    if (result->content_col_idx == DConstants::INVALID_INDEX) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Blocks mode requires a '",
                              result->content_column, "' column"));
    }
    // level, encoding, attributes are optional
  }

  return std::move(result);
}

//===--------------------------------------------------------------------===//
// Initialize Global
//===--------------------------------------------------------------------===//

void WriteMarkdownBindData::WriteHeader(ClientContext&,
                                        message::Buffer& out) const {
  std::string head;
  if (markdown_mode == MarkdownMode::TABLE) {
    if (header) {
      head = MarkdownCopyFunction::RenderTableHeader(*this);
    }
  } else if (!frontmatter.empty()) {
    head = MarkdownCopyFunction::RenderFrontmatter(*this);
  }
  if (!head.empty()) {
    message::Writer writer(out);
    writer.Write(head);
    writer.Commit(false);
  }
}

//===--------------------------------------------------------------------===//
// Initialize Local
//===--------------------------------------------------------------------===//

static ByteSet CellSpecials(const WriteMarkdownBindData& bind_data) {
  ByteSet specials;
  if (bind_data.escape_pipes) {
    specials.Add('|');
  }
  if (bind_data.escape_newlines) {
    specials.Add('\n');
    specials.Add('\r');
  }
  return specials;
}

struct MarkdownCellEscape {
  static idx_t Size(std::string_view value, const void* specials) {
    return markdown_utils::TableCellSize(
      value, *static_cast<const ByteSet*>(specials));
  }
  static constexpr idx_t PLAIN_EXTRA = 0;
  static char* Write(char* out, std::string_view value, const void* specials) {
    return markdown_utils::WriteTableCell(
      out, value, *static_cast<const ByteSet*>(specials));
  }
  static char* WritePlain(char* out, std::string_view value) {
    memcpy(out, value.data(), value.size());
    return out + value.size();
  }
};

void MarkdownCopyFunction::InitializeLocalState(
  const WriteMarkdownBindData& bind_data, WriteMarkdownLocalState& lstate) {
  auto result = &lstate;
  result->cell_specials = CellSpecials(bind_data);
  result->cell_sources.reserve(bind_data.column_types.size());
  for (const auto& type : bind_data.column_types) {
    result->cell_sources.push_back(ValueTextColumn::Source(type));
  }
  const auto columns = bind_data.column_types.size();
  result->cell_data.resize(columns);
  result->cell_values.resize(columns);
  result->cell_texts.resize(columns);
  result->cell_columns.resize(columns);
  result->block_type = MarkdownTypes::MdBlockType();
  const auto& null_value = bind_data.null_value;
  const auto null_size =
    markdown_utils::TableCellSize(null_value, result->cell_specials);
  result->escaped_null.resize_and_overwrite(null_size, [&](char* out, size_t) {
    markdown_utils::WriteTableCell(out, null_value, result->cell_specials);
    return null_size;
  });
}

namespace {

class MarkdownCopyEncoder final : public CopyRowsEncoder {
 public:
  MarkdownCopyEncoder(ClientContext& context,
                      const WriteMarkdownBindData& bind_data)
    : bind_data(bind_data) {
    MarkdownCopyFunction::InitializeLocalState(bind_data, lstate);
    lstate.zone = context.TimeZone();
  }

  void Encode(DataChunk& chunk, message::Buffer& out) final {
    MarkdownCopyFunction::RenderChunk(bind_data, lstate, chunk, out);
  }

  void Finish(message::Buffer& out) final {
    MarkdownCopyFunction::RenderBlocks(lstate, out);
  }

 private:
  const WriteMarkdownBindData& bind_data;
  WriteMarkdownLocalState lstate;
};

}  // namespace

std::unique_ptr<CopyRowsEncoder> WriteMarkdownBindData::MakeEncoder(
  ClientContext& context) const {
  return std::make_unique<MarkdownCopyEncoder>(context, *this);
}

void MarkdownCopyFunction::RenderChunk(const WriteMarkdownBindData& bind_data,
                                       WriteMarkdownLocalState& lstate,
                                       DataChunk& input, message::Buffer& out) {
  if (bind_data.markdown_mode == WriteMarkdownBindData::MarkdownMode::TABLE) {
    // Table mode: render rows
    const auto count = input.size();
    lstate.cell_arena.Reset();
    std::vector<Vector> texts;
    texts.reserve(input.ColumnCount());
    ValueTextFraming framing;
    framing.null_text = lstate.escaped_null;
    framing.zone = lstate.zone.get();
    for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
      auto& data = lstate.cell_data[col_idx];
      const auto source = lstate.cell_sources[col_idx];
      auto& vector = input.data[col_idx];
      if (source == ValueTextSource::VALUE) {
        vector.ToUnifiedFormat(data);
        lstate.cell_columns[col_idx] =
          lstate.cell_values[col_idx].Bind<TextForm::DuckDB>(vector.GetType(),
                                                             data, framing);
        continue;
      }
      if (source == ValueTextSource::STRING) {
        vector.ToUnifiedFormat(data);
      } else {
        texts.emplace_back(LogicalType::VARCHAR);
        VectorOperations::DefaultCast(vector, texts.back(), count);
        texts.back().ToUnifiedFormat(data);
      }
      auto& cell = lstate.cell_texts[col_idx];
      cell.data = &data;
      cell.context = &lstate.cell_specials;
      cell.null_text = lstate.escaped_null;
      cell.arena = &lstate.cell_arena;
      lstate.cell_columns[col_idx] = BindTextStrings<MarkdownCellEscape>(cell);
    }
    AppendTableRows(lstate, count, out);
  } else if (bind_data.markdown_mode ==
             WriteMarkdownBindData::MarkdownMode::DOCUMENT) {
    // Document mode: render sections
    const auto count = input.size();
    Vector levels(LogicalType::INTEGER);
    Vector titles(LogicalType::VARCHAR);
    Vector contents(LogicalType::VARCHAR);
    UnifiedVectorFormat level_data;
    UnifiedVectorFormat title_data;
    UnifiedVectorFormat content_data;
    const bool has_level = bind_data.level_col_idx != DConstants::INVALID_INDEX;
    const bool has_title = bind_data.title_col_idx != DConstants::INVALID_INDEX;
    const bool has_content =
      bind_data.content_col_idx != DConstants::INVALID_INDEX;
    if (has_level) {
      VectorOperations::DefaultCast(input.data[bind_data.level_col_idx], levels,
                                    count);
      levels.ToUnifiedFormat(level_data);
    }
    if (has_title) {
      VectorOperations::DefaultCast(input.data[bind_data.title_col_idx], titles,
                                    count);
      titles.ToUnifiedFormat(title_data);
    }
    if (has_content) {
      VectorOperations::DefaultCast(input.data[bind_data.content_col_idx],
                                    contents, count);
      contents.ToUnifiedFormat(content_data);
    }
    message::Writer writer(out);
    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      int32_t level = 1;
      if (has_level) {
        const auto idx = level_data.sel->get_index(row_idx);
        if (level_data.validity.RowIsValid(idx)) {
          level = UnifiedVectorFormat::GetData<int32_t>(level_data)[idx];
        }
      }
      std::string_view title;
      if (has_title) {
        const auto idx = title_data.sel->get_index(row_idx);
        if (title_data.validity.RowIsValid(idx)) {
          title =
            UnifiedVectorFormat::GetData<string_t>(title_data)[idx].AsView();
        }
      }
      std::string_view content;
      if (has_content) {
        const auto idx = content_data.sel->get_index(row_idx);
        if (content_data.validity.RowIsValid(idx)) {
          content =
            UnifiedVectorFormat::GetData<string_t>(content_data)[idx].AsView();
        }
      }

      WriteSection(writer, level, title, content, bind_data);
    }
    writer.Commit(false);
  } else {
    const auto count = input.size();
    const auto& block_type = lstate.block_type;
    const auto& attributes_type =
      StructType::GetChildType(block_type, Vocab::ATTRIBUTES_IDX);
    Vector kinds(LogicalType::VARCHAR);
    Vector element_types(LogicalType::VARCHAR);
    Vector contents(LogicalType::VARCHAR);
    Vector levels(LogicalType::INTEGER);
    Vector encodings(LogicalType::VARCHAR);
    Vector attributes(attributes_type);
    UnifiedVectorFormat kind_data;
    UnifiedVectorFormat element_type_data;
    UnifiedVectorFormat content_data;
    UnifiedVectorFormat level_data;
    UnifiedVectorFormat encoding_data;
    const auto load = [&](idx_t col_idx, Vector& target,
                          UnifiedVectorFormat& data) {
      if (col_idx == DConstants::INVALID_INDEX) {
        return false;
      }
      VectorOperations::DefaultCast(input.data[col_idx], target, count);
      target.ToUnifiedFormat(data);
      return true;
    };
    const bool has_kind = load(bind_data.kind_col_idx, kinds, kind_data);
    load(bind_data.element_type_col_idx, element_types, element_type_data);
    load(bind_data.content_col_idx, contents, content_data);
    const bool has_level = load(bind_data.level_col_idx, levels, level_data);
    const bool has_encoding =
      load(bind_data.encoding_col_idx, encodings, encoding_data);
    RecursiveUnifiedVectorFormat attribute_data;
    const bool has_attributes =
      bind_data.attributes_col_idx != DConstants::INVALID_INDEX;
    if (has_attributes) {
      VectorOperations::DefaultCast(input.data[bind_data.attributes_col_idx],
                                    attributes, count);
      Vector::RecursiveToUnifiedFormat(attributes, attribute_data);
    }
    auto& arena = lstate.block_arena;
    const auto own = [&](std::string_view text) {
      if (text.empty()) {
        return std::string_view();
      }
      auto data = char_ptr_cast(arena.Allocate(text.size()));
      memcpy(data, text.data(), text.size());
      return std::string_view(data, text.size());
    };
    const auto text = [&](bool present, const UnifiedVectorFormat& data,
                          idx_t row_idx, const char* absent) {
      if (present) {
        const auto idx = data.sel->get_index(row_idx);
        if (data.validity.RowIsValid(idx)) {
          const auto& value = UnifiedVectorFormat::GetData<string_t>(data)[idx];
          return own(std::string_view(value.GetData(), value.GetSize()));
        }
      }
      return std::string_view(absent);
    };
    std::vector<std::pair<std::string_view, std::string_view>> row_attributes;
    irs::containers::ReserveMore(lstate.blocks, count);
    for (idx_t row_idx = 0; row_idx < count; row_idx++) {
      MdBlockView block;
      block.valid = true;
      block.kind = text(has_kind, kind_data, row_idx, Vocab::KIND_BLOCK);
      block.element_type = text(true, element_type_data, row_idx, "");
      block.content = text(true, content_data, row_idx, "");
      if (has_level) {
        const auto level_idx = level_data.sel->get_index(row_idx);
        if (level_data.validity.RowIsValid(level_idx)) {
          block.level =
            UnifiedVectorFormat::GetData<int32_t>(level_data)[level_idx];
          block.has_level = true;
        }
      }
      block.encoding =
        text(has_encoding, encoding_data, row_idx, Vocab::ENCODING_TEXT);
      if (has_attributes) {
        row_attributes.clear();
        ForEachMdBlockAttribute(
          attribute_data, row_idx,
          [&](std::string_view key, std::string_view value) {
            row_attributes.emplace_back(own(key), own(value));
          });
        if (!row_attributes.empty()) {
          auto entries =
            reinterpret_cast<std::pair<std::string_view, std::string_view>*>(
              arena.AllocateAligned(row_attributes.size() *
                                    sizeof(row_attributes[0])));
          absl::c_copy(row_attributes, entries);
          block.attributes.entries = entries;
          block.attributes.count = row_attributes.size();
        }
      }
      lstate.blocks.push_back(block);
    }
  }
}

//===--------------------------------------------------------------------===//
// Batches
//===--------------------------------------------------------------------===//

CopyFunctionExecutionMode MarkdownCopyFunction::ExecutionMode(
  bool preserve_insertion_order, bool supports_batch_index,
  const FunctionData& bind_data) {
  if (downCast<WriteMarkdownBindData>(bind_data).markdown_mode ==
      WriteMarkdownBindData::MarkdownMode::BLOCKS) {
    return supports_batch_index
             ? CopyFunctionExecutionMode::BATCH_COPY_TO_FILE
             : CopyFunctionExecutionMode::REGULAR_COPY_TO_FILE;
  }
  return CopyFunction::ParallelUnlessOrdered(preserve_insertion_order,
                                             supports_batch_index, bind_data);
}

void MarkdownCopyFunction::RenderBlocks(WriteMarkdownLocalState& lstate,
                                        message::Buffer& out) {
  if (lstate.blocks.empty()) {
    return;
  }
  // ONE renderer for md_blocks, shared with md_blocks_to_md. This path
  // used to have its own row-at-a-time walk, which could not absorb inline
  // runs and rendered `# H` + empty paragraph + inlines with two spurious
  // blank lines between heading and body.
  JSONTreeParser parser;
  const auto text =
    MdBlockFunctions::RenderMdBlocksToMarkdown(parser, lstate.blocks);
  lstate.blocks.clear();
  lstate.block_arena.Reset();
  message::Writer writer(out);
  writer.Write(text);
  writer.Commit(false);
}

//===--------------------------------------------------------------------===//
// Table Mode Helpers
//===--------------------------------------------------------------------===//

std::string MarkdownCopyFunction::DetectAlignment(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DECIMAL:
      return "right";
    case LogicalTypeId::BOOLEAN:
      return "center";
    default:
      return "left";
  }
}

std::string MarkdownCopyFunction::RenderTableHeader(
  const WriteMarkdownBindData& bind_data) {
  std::string result;
  markdown_utils::AppendTableRow(result, bind_data.column_names,
                                 CellSpecials(bind_data));
  markdown_utils::AppendTableSeparator(result, bind_data.alignments.size(),
                                       bind_data.alignments);
  return result;
}

void MarkdownCopyFunction::AppendTableRows(WriteMarkdownLocalState& lstate,
                                           idx_t count, message::Buffer& out) {
  TextRowShape shape;
  shape.before = "| ";
  shape.delimiter = " | ";
  shape.after = " |\n";
  lstate.rows.Measure(lstate.cell_columns, 0, count, shape);
  idx_t total = 0;
  for (idx_t row = 0; row < count; row++) {
    total += lstate.rows.RowSize(row);
  }
  message::Writer writer(out);
  writer.Write(total, [&](uint8_t* data) {
    return lstate.rows.Write(lstate.cell_columns, shape, 0, count,
                             char_ptr_cast(data));
  });
  writer.Commit(false);
}

//===--------------------------------------------------------------------===//
// Document Mode Helpers
//===--------------------------------------------------------------------===//

std::string MarkdownCopyFunction::RenderFrontmatter(
  const WriteMarkdownBindData& bind_data) {
  if (bind_data.frontmatter.empty()) {
    return "";
  }
  return absl::StrCat("---\n", bind_data.frontmatter, "\n---\n\n");
}

void MarkdownCopyFunction::WriteSection(
  message::Writer& writer, int32_t level, std::string_view title,
  std::string_view content, const WriteMarkdownBindData& bind_data) {
  if (level == 0) {
    // Level 0 sections output raw content (typically YAML frontmatter)
    if (!content.empty()) {
      writer.Write("---\n");
      writer.Write(content);
      writer.Write("\n---\n\n");
    }
    return;
  }

  if (!title.empty()) {
    writer.Write(std::string_view(
      "######", NumericCast<size_t>(std::min(std::max(level, 1), 6))));
    writer.Write(" ");
    writer.Write(title);
    writer.Write("\n");
  }

  // Content
  if (!content.empty()) {
    writer.Write("\n");
    writer.Write(content);
    writer.Write("\n");
  }

  // Blank lines between sections
  for (int32_t i = 0; i < bind_data.blank_lines; i++) {
    writer.Write("\n");
  }
}

}  // namespace duckdb
