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

#include "server/function/scalar/markdown/extraction_functions.hpp"

#include "iresearch/utils/containers/indexes.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/iterator.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/markdown/document.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/formats/markdown/vector_writer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Code Block Extraction - Scalar Function
//===--------------------------------------------------------------------===//

static void CodeBlockExtractionFunction(DataChunk& args, ExpressionState& state,
                                        Vector& result) {
  markdown_writer::ExecuteListExtraction(
    args, result,
    [](std::string_view markdown, idx_t) {
      return std::optional(markdown_utils::ExtractCodeBlocks(markdown, ""));
    },
    [](Vector& block, idx_t row, const markdown_utils::CodeBlock& code_block) {
      markdown_writer::WriteFields(block, row, code_block.language,
                                   code_block.code, code_block.line_number,
                                   code_block.info_string);
    });
}

//===--------------------------------------------------------------------===//
// Link Extraction - Scalar Function
//===--------------------------------------------------------------------===//

static void LinkExtractionFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  markdown_writer::ExecuteListExtraction(
    args, result,
    [](std::string_view markdown, idx_t) {
      return std::optional(markdown_utils::ExtractLinks(markdown));
    },
    [](Vector& entry, idx_t row, const markdown_utils::MarkdownLink& link) {
      markdown_writer::WriteFields(entry, row, link.text, link.url,
                                   markdown_writer::OptionalText{link.title},
                                   link.is_reference, link.line_number);
    });
}

//===--------------------------------------------------------------------===//
// Image Extraction - Scalar Function
//===--------------------------------------------------------------------===//

static void ImageExtractionFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
  markdown_writer::ExecuteListExtraction(
    args, result,
    [](std::string_view markdown, idx_t) {
      return std::optional(markdown_utils::ExtractImages(markdown));
    },
    [](Vector& entry, idx_t row, const markdown_utils::MarkdownImage& image) {
      markdown_writer::WriteFields(entry, row, image.alt_text, image.url,
                                   markdown_writer::OptionalText{image.title},
                                   image.line_number);
    });
}

//===--------------------------------------------------------------------===//
// Wikilink Extraction - Scalar Function (Obsidian / wiki-style [[...]],
// ![[...]])
//===--------------------------------------------------------------------===//

static void WikilinkExtractionFunction(DataChunk& args, ExpressionState& state,
                                       Vector& result) {
  markdown_writer::ExecuteListExtraction(
    args, result,
    [](std::string_view markdown, idx_t) {
      return std::optional(markdown_utils::ExtractWikilinks(markdown));
    },
    markdown_writer::WriteWikilink);
}

//===--------------------------------------------------------------------===//
// Tag Extraction - Scalar Function (inline #tags)
//===--------------------------------------------------------------------===//

static void TagExtractionFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  markdown_writer::ExecuteListExtraction(
    args, result,
    [](std::string_view markdown, idx_t) {
      return std::optional(markdown_utils::ExtractTags(markdown));
    },
    markdown_writer::WriteTag);
}

//===--------------------------------------------------------------------===//
// Table Row Extraction - Scalar Function (renamed from md_extract_tables)
//===--------------------------------------------------------------------===//

struct TableCell {
  idx_t table_index;
  bool header;
  idx_t row_index;
  idx_t column_index;
  const std::string* value;
  const markdown_utils::MarkdownTable* table;
};

static void TableRowExtractionFunction(DataChunk& args, ExpressionState& state,
                                       Vector& result) {
  irs::TrackedVector<markdown_utils::MarkdownTable> tables;
  markdown_writer::ExecuteListExtraction(
    args, result,
    [&](std::string_view markdown, idx_t) {
      tables = markdown_utils::ExtractTables(markdown);
      irs::TrackedVector<TableCell> cells;
      for (idx_t table_idx = 0; table_idx < tables.size(); table_idx++) {
        const auto& table = tables[table_idx];
        irs::containers::ReserveMore(cells, table.headers.size());
        for (idx_t col_idx = 0; col_idx < table.headers.size(); col_idx++) {
          cells.push_back(
            {table_idx, true, 0, col_idx, &table.headers[col_idx], &table});
        }
        for (idx_t row_idx = 0; row_idx < table.rows.size(); row_idx++) {
          const auto& row = table.rows[row_idx];
          irs::containers::ReserveMore(cells, row.size());
          for (idx_t col_idx = 0; col_idx < row.size(); col_idx++) {
            cells.push_back(
              {table_idx, false, row_idx + 1, col_idx, &row[col_idx], &table});
          }
        }
      }
      return std::optional(std::move(cells));
    },
    [](Vector& entry, idx_t row, const TableCell& cell) {
      const auto& table = *cell.table;
      markdown_writer::WriteFields(
        entry, row, cell.table_index,
        cell.header ? std::string_view("header") : std::string_view("data"),
        cell.row_index, cell.column_index, *cell.value, table.line_number,
        table.num_columns, table.num_rows);
    });
}

//===--------------------------------------------------------------------===//
// Section Extraction - Scalar Function
//===--------------------------------------------------------------------===//

static void WriteSection(Vector& entry, idx_t row,
                         const markdown_utils::MarkdownSection& section) {
  markdown_writer::WriteFields(entry, row, section.id, section.section_path,
                               section.level, section.title, section.content,
                               markdown_writer::OptionalText{section.parent_id},
                               section.start_line, section.end_line);
}

static void SectionExtractionFunction(DataChunk& args, ExpressionState& state,
                                      Vector& result) {
  std::optional<VectorIterator<int32_t>> min_levels;
  std::optional<VectorIterator<int32_t>> max_levels;
  std::optional<VectorIterator<string_t>> content_modes;
  if (args.ColumnCount() > 1) {
    min_levels = args.data[1].Values<int32_t>();
    max_levels = args.data[2].Values<int32_t>();
  }
  if (args.ColumnCount() > 3) {
    content_modes = args.data[3].Values<string_t>();
  }
  markdown_writer::ExecuteListExtraction(
    args, result,
    [&](std::string_view markdown, idx_t row)
      -> std::optional<irs::TrackedVector<markdown_utils::MarkdownSection>> {
      int32_t min_level = 1;
      int32_t max_level = 6;
      std::string_view content_mode = "minimal";
      if (min_levels) {
        const auto min_entry = (*min_levels)[row];
        const auto max_entry = (*max_levels)[row];
        if (!min_entry.IsValid() || !max_entry.IsValid()) {
          return std::nullopt;
        }
        min_level = min_entry.GetValue();
        max_level = max_entry.GetValue();
      }
      if (content_modes) {
        const auto mode_entry = (*content_modes)[row];
        if (!mode_entry.IsValid()) {
          return std::nullopt;
        }
        content_mode = mode_entry.GetValue().AsView();
      }
      return markdown_utils::ExtractSections(markdown, min_level, max_level,
                                             true, content_mode);
    },
    WriteSection);
}

//===--------------------------------------------------------------------===//
// Table JSON Extraction - Scalar Function
//===--------------------------------------------------------------------===//

static void TableJSONExtractionFunction(DataChunk& args, ExpressionState& state,
                                        Vector& result) {
  irs::TrackedVector<markdown_utils::MarkdownTable> tables;
  markdown_writer::ExecuteListExtraction(
    args, result,
    [&](std::string_view markdown, idx_t) {
      tables = markdown_utils::ExtractTables(markdown);
      return std::optional(
        irs::Indexes<idx_t, irs::TrackedVector>(tables.size()));
    },
    [&](Vector& entry, idx_t row, idx_t table_idx) {
      const auto& table = tables[table_idx];
      markdown_writer::WriteFields(entry, row, table_idx, table.line_number,
                                   table.headers.size(), table.rows.size());
      markdown_writer::WriteStringList(StructVector::GetEntries(entry)[4], row,
                                       table.headers);
      auto& table_data = StructVector::GetEntries(entry)[5];
      const auto offset =
        markdown_writer::WriteList(table_data, row, table.rows.size());
      auto& cells = ListVector::GetChildMutable(table_data);
      for (idx_t row_idx = 0; row_idx < table.rows.size(); row_idx++) {
        markdown_writer::WriteStringList(cells, offset + row_idx,
                                         table.rows[row_idx]);
      }
    });
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

void MarkdownExtractionFunctions::Register(BuiltinFunctions& loader) {
  // Define return types for scalar functions
  auto code_block_struct_type =
    LogicalType::STRUCT({{"language", LogicalType(LogicalTypeId::VARCHAR)},
                         {"code", LogicalType(LogicalTypeId::VARCHAR)},
                         {"line_number", LogicalType(LogicalTypeId::BIGINT)},
                         {"info_string", LogicalType(LogicalTypeId::VARCHAR)}});

  auto link_struct_type =
    LogicalType::STRUCT({{"text", LogicalType(LogicalTypeId::VARCHAR)},
                         {"url", LogicalType(LogicalTypeId::VARCHAR)},
                         {"title", LogicalType(LogicalTypeId::VARCHAR)},
                         {"is_reference", LogicalType(LogicalTypeId::BOOLEAN)},
                         {"line_number", LogicalType(LogicalTypeId::BIGINT)}});

  auto image_struct_type =
    LogicalType::STRUCT({{"alt_text", LogicalType(LogicalTypeId::VARCHAR)},
                         {"url", LogicalType(LogicalTypeId::VARCHAR)},
                         {"title", LogicalType(LogicalTypeId::VARCHAR)},
                         {"line_number", LogicalType(LogicalTypeId::BIGINT)}});

  auto wikilink_struct_type = markdown_writer::WikilinkType();
  auto tag_struct_type = markdown_writer::TagType();

  auto table_row_struct_type =
    LogicalType::STRUCT({{"table_index", LogicalType(LogicalTypeId::BIGINT)},
                         {"row_type", LogicalType(LogicalTypeId::VARCHAR)},
                         {"row_index", LogicalType(LogicalTypeId::BIGINT)},
                         {"column_index", LogicalType(LogicalTypeId::BIGINT)},
                         {"cell_value", LogicalType(LogicalTypeId::VARCHAR)},
                         {"line_number", LogicalType(LogicalTypeId::BIGINT)},
                         {"num_columns", LogicalType(LogicalTypeId::BIGINT)},
                         {"num_rows", LogicalType(LogicalTypeId::BIGINT)}});

  auto table_json_struct_type = LogicalType::STRUCT(
    {{"table_index", LogicalType(LogicalTypeId::BIGINT)},
     {"line_number", LogicalType(LogicalTypeId::BIGINT)},
     {"num_columns", LogicalType(LogicalTypeId::BIGINT)},
     {"num_rows", LogicalType(LogicalTypeId::BIGINT)},
     {"headers", LogicalType::LIST(LogicalType(LogicalTypeId::VARCHAR))},
     {"table_data", LogicalType::LIST(LogicalType::LIST(
                      LogicalType(LogicalTypeId::VARCHAR)))}});

  const auto add = [&](ScalarFunction function, std::string description,
                       std::string example) {
    loader.AddFunction(std::move(function))
      .descriptions.push_back({
        .description = std::move(description),
        .examples = {std::move(example)},
        .categories = {"markdown"},
      });
  };

  add(ScalarFunction("md_extract_code_blocks", {MarkdownTypes::MarkdownType()},
                     LogicalType::LIST(code_block_struct_type),
                     CodeBlockExtractionFunction),
      "Extract fenced and indented code blocks from Markdown content.",
      "md_extract_code_blocks('```sql\nSELECT 1;\n```')");
  add(
    ScalarFunction("md_extract_links", {MarkdownTypes::MarkdownType()},
                   LogicalType::LIST(link_struct_type), LinkExtractionFunction),
    "Extract hyperlinks from Markdown content.",
    "md_extract_links('[Example](https://example.com)')");
  add(ScalarFunction("md_extract_images", {MarkdownTypes::MarkdownType()},
                     LogicalType::LIST(image_struct_type),
                     ImageExtractionFunction),
      "Extract images from Markdown content.",
      "md_extract_images('![Logo](logo.png)')");
  add(ScalarFunction("md_extract_wikilinks", {MarkdownTypes::MarkdownType()},
                     LogicalType::LIST(wikilink_struct_type),
                     WikilinkExtractionFunction),
      "Extract wiki-style links and embeds from Markdown content.",
      "md_extract_wikilinks('[[Page Name]]')");
  add(ScalarFunction("md_extract_tags", {MarkdownTypes::MarkdownType()},
                     LogicalType::LIST(tag_struct_type), TagExtractionFunction),
      "Extract hashtag tags from Markdown content.",
      "md_extract_tags('Tag #important text')");

  // Register md_extract_table_rows scalar function (renamed from
  // md_extract_tables)
  ScalarFunction table_rows_func(
    "md_extract_table_rows", {MarkdownTypes::MarkdownType()},
    LogicalType::LIST(table_row_struct_type), TableRowExtractionFunction);

  // Register md_extract_tables_json scalar function
  ScalarFunction tables_json_func(
    "md_extract_tables_json", {MarkdownTypes::MarkdownType()},
    LogicalType::LIST(table_json_struct_type), TableJSONExtractionFunction);

  // Both extract through ExtractTables, which calls GetInlineText on every
  // cell, and GetInlineText throws InvalidInputException past MAX_INLINE_DEPTH.
  // On v2.0 an unmarked scalar function that throws an execution error has the
  // throw rewritten into an InternalException, which defeats the depth cap's
  // readable message (measured on v2.0-cyanoptera). The other extractors here
  // reach no such throw.
  //
  // As with md_to_html/md_to_text, this is not inert on v1.5: it makes the
  // planner more conservative around these two functions.
  // See
  // tests/sqllogic/any/duck/markdown/markdown_table_extraction_fallible.test.
  table_rows_func.SetFallible();
  tables_json_func.SetFallible();

  add(std::move(table_rows_func),
      "Extract table cell rows from Markdown content.",
      "md_extract_table_rows('| a | b |\n|---|---|\n| 1 | 2 |')");
  add(std::move(tables_json_func),
      "Extract tables from Markdown content as structured objects.",
      "md_extract_tables_json('| a | b |\n|---|---|\n| 1 | 2 |')");

  // Register md_extract_sections scalar function
  LogicalType section_struct_type =
    LogicalType::STRUCT({{"section_id", LogicalType::VARCHAR},
                         {"section_path", LogicalType::VARCHAR},
                         {"level", LogicalType::INTEGER},
                         {"title", LogicalType::VARCHAR},
                         {"content", MarkdownTypes::MarkdownType()},
                         {"parent_id", LogicalType::VARCHAR},
                         {"start_line", LogicalType::BIGINT},
                         {"end_line", LogicalType::BIGINT}});

  // Register main function with MARKDOWN type
  ScalarFunction sections_func(
    "md_extract_sections", {MarkdownTypes::MarkdownType()},
    LogicalType::LIST(section_struct_type), SectionExtractionFunction);

  // Register overload for VARCHAR with level filtering
  ScalarFunction sections_levels_func(
    "md_extract_sections",
    {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER},
    LogicalType::LIST(section_struct_type), SectionExtractionFunction);

  // Register overload for VARCHAR with level filtering and content_mode
  ScalarFunction sections_content_mode_func(
    "md_extract_sections",
    {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER,
     LogicalType::VARCHAR},
    LogicalType::LIST(section_struct_type), SectionExtractionFunction);

  sections_content_mode_func.SetFallible();

  ScalarFunctionSet sections_set("md_extract_sections");
  sections_set.AddFunction(sections_func);
  sections_set.AddFunction(sections_levels_func);
  sections_set.AddFunction(sections_content_mode_func);

  loader.AddFunction(std::move(sections_set)).descriptions = {
    {
      .description = "Extract all sections from Markdown content.",
      .examples = {"md_extract_sections('# Header\nContent')"},
      .categories = {"markdown"},
    },
    {
      .description =
        "Extract sections within a heading level range from Markdown content.",
      .examples = {"md_extract_sections('# Header\n## Sub\nContent', 1, 2)"},
      .categories = {"markdown"},
    },
    {
      .description =
        "Extract sections with specified level range and content mode.",
      .examples =
        {"md_extract_sections('# Header\n## Sub\nContent', 1, 2, 'minimal')"},
      .categories = {"markdown"},
    },
  };
}

}  // namespace duckdb
