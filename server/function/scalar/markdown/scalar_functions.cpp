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

#include "server/function/scalar/markdown/scalar_functions.hpp"

#include <absl/container/btree_map.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/formats/markdown/document.hpp"
#include "server/formats/markdown/types.hpp"
#include "server/formats/markdown/vector_writer.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

[[noreturn]] void ThrowMarkdownError(const char* action,
                                     const std::exception& e) {
  throw InvalidInputException("Error %s: %s", action,
                              ErrorData(e).RawMessage());
}

template<auto CONVERT>
void ConvertMarkdown(DataChunk& args, Vector& result, const char* action) {
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, args.size(), [&](const string_t& markdown) {
      if (markdown.GetSize() == 0) {
        return string_t();
      }
      try {
        return StringVector::AddString(result, CONVERT(markdown.AsView()));
      } catch (const std::exception& e) {
        ThrowMarkdownError(action, e);
      }
    });
}

template<typename WRITE>
void ForEachMarkdown(DataChunk& args, Vector& result, const char* action,
                     WRITE&& write) {
  const auto markdowns = args.data[0].Values<string_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  for (idx_t row = 0; row < args.size(); row++) {
    const auto markdown = markdowns[row];
    if (!markdown.IsValid()) {
      FlatVector::SetNull(result, row, true);
      continue;
    }
    try {
      write(row, markdown.GetValue().AsView());
    } catch (const std::exception& e) {
      ThrowMarkdownError(action, e);
    }
  }
}

}  // namespace

void MarkdownFunctions::Register(BuiltinFunctions& loader) {
  RegisterValidationFunction(loader);
  RegisterConversionFunctions(loader);
  RegisterMarkdownTypeFunctions(loader);
  RegisterStatsFunctions(loader);
  RegisterMetadataFunctions(loader);
}

void MarkdownFunctions::RegisterValidationFunction(BuiltinFunctions& loader) {
  // md_valid function - validates markdown content
  ScalarFunction md_valid_fun(
    "md_valid", {LogicalType::VARCHAR}, LogicalType::BOOLEAN,
    [](DataChunk& args, ExpressionState& state, Vector& result) {
      auto& input_vector = args.data[0];

      // Was UnaryExecutor::ExecuteWithNulls, which DuckDB v2.0
      // removed. A plain Execute is the exact equivalent here,
      // not an approximation: ExecuteWithNulls copies the input
      // validity into the result mask and then SKIPS the lambda
      // for null rows, so the old lambda's `if (!RowIsValid)
      // return false` branch was unreachable and a NULL input
      // has always produced NULL. Execute propagates nulls the
      // same way, so this preserves that exactly.
      //
      // Do not "simplify" this into a loop that writes false for
      // null inputs -- that silently turns NULL into FALSE for
      // non-constant inputs, which is the regression this
      // comment exists to prevent.
      UnaryExecutor::Execute<string_t, bool>(
        input_vector, result, args.size(),
        [](string_t md_str) { return md_str.GetSize() != 0; });
    });

  loader.AddFunction(std::move(md_valid_fun))
    .descriptions.push_back({
      .description = "False for an empty string and true for any other: every "
                     "text is a valid CommonMark document.",
      .examples = {"md_valid('# Hello')"},
      .categories = {"markdown"},
    });
}

void MarkdownFunctions::RegisterConversionFunctions(BuiltinFunctions& loader) {
  const auto markdown_type = MarkdownTypes::MarkdownType();

  // md_to_html function
  ScalarFunction md_to_html_fun(
    "md_to_html", {markdown_type}, LogicalType::VARCHAR,
    [](DataChunk& args, ExpressionState&, Vector& result) {
      ConvertMarkdown<[](std::string_view markdown) {
        return markdown_utils::MarkdownToHTML(markdown);
      }>(args, result, "converting Markdown to HTML");
    });

  // md_to_text function (for FTS)
  ScalarFunction md_to_text_fun(
    "md_to_text", {markdown_type}, LogicalType::VARCHAR,
    [](DataChunk& args, ExpressionState&, Vector& result) {
      ConvertMarkdown<markdown_utils::MarkdownToText>(
        args, result, "converting Markdown to text");
    });

  // Both convert through a third-party renderer and rethrow its failures as
  // InvalidInputException. v2.0 requires a scalar function that can throw at
  // execution time to declare it, or the throw becomes an InternalException
  // complaining the function is not marked fallible.
  //
  // Called directly, NOT through a compat shim: SetFallible() is identical on
  // v1.5 (function.hpp:211) and on main, so a probe would take the same branch
  // on both -- feature detection that detects nothing.
  //
  // It is NOT inert on v1.5 either. `errors` feeds BoundFunctionExpression::
  // CanThrow(), which gates conjunct reordering (expression_heuristics,
  // adaptive_filter), filter pushdown (pushdown_get/_projection/_outer_join)
  // and dictionary-expression caching (execute_function.cpp). Declaring it
  // makes the shipped planner strictly more conservative around these two
  // functions -- safe in direction, but a real change.
  md_to_html_fun.SetFallible();
  md_to_text_fun.SetFallible();

  loader.AddFunction(std::move(md_to_html_fun))
    .descriptions.push_back({
      .description = "Convert Markdown text to HTML.",
      .examples = {"md_to_html('# Title')"},
      .categories = {"markdown"},
    });
  loader.AddFunction(std::move(md_to_text_fun))
    .descriptions.push_back({
      .description = "Convert Markdown text to plain text.",
      .examples = {"md_to_text('# Title')"},
      .categories = {"markdown"},
    });
}

void MarkdownFunctions::RegisterMarkdownTypeFunctions(
  BuiltinFunctions& loader) {
  auto markdown_type = MarkdownTypes::MarkdownType();

  // value_to_md function (convert any value to Markdown)
  ScalarFunction value_to_md_fun(
    "value_to_md", {LogicalType::ANY}, markdown_type,
    [](DataChunk& args, ExpressionState&, Vector& result) {
      VectorOperations::DefaultCast(args.data[0], result, args.size());
    });

  loader.AddFunction(std::move(value_to_md_fun))
    .descriptions.push_back({
      .description = "Convert any value to a Markdown formatted string.",
      .examples = {"value_to_md(42)"},
      .categories = {"markdown"},
    });
}

namespace {

void StatsFunction(DataChunk& args, ExpressionState&, Vector& result) {
  std::optional<VectorIterator<bool>> exacts;
  if (args.ColumnCount() == 2) {
    exacts = args.data[1].Values<bool>();
  }
  ForEachMarkdown(args, result, "computing Markdown stats",
                  [&](idx_t row, std::string_view markdown) {
                    bool exact = false;
                    if (exacts) {
                      const auto entry = (*exacts)[row];
                      if (!entry.IsValid()) {
                        FlatVector::SetNull(result, row, true);
                        return;
                      }
                      exact = entry.GetValue();
                    }
                    markdown_writer::WriteStats(
                      result, row,
                      markdown_utils::CalculateStats(markdown, exact));
                  });
}

void ExtractSectionFunction(DataChunk& args, ExpressionState&, Vector& result) {
  const auto sections = args.data[1].Values<string_t>();
  std::optional<VectorIterator<bool>> includes;
  if (args.ColumnCount() == 3) {
    includes = args.data[2].Values<bool>();
  }
  ForEachMarkdown(
    args, result, "extracting a Markdown section",
    [&](idx_t row, std::string_view markdown) {
      const auto section = sections[row];
      bool include = false;
      bool valid = section.IsValid();
      if (includes) {
        const auto entry = (*includes)[row];
        valid = valid && entry.IsValid();
        include = valid && entry.GetValue();
      }
      if (!valid) {
        markdown_writer::WriteNull(result, row);
        return;
      }
      const auto section_id = section.GetValue().AsView();
      if (markdown.empty() || section_id.empty()) {
        markdown_writer::WriteString(result, row, std::string_view());
        return;
      }
      markdown_writer::WriteString(
        result, row,
        markdown_utils::ExtractSection(markdown, section_id, include));
    });
}

}  // namespace

void MarkdownFunctions::RegisterStatsFunctions(BuiltinFunctions& loader) {
  auto markdown_type = MarkdownTypes::MarkdownType();

  // md_stats function - returns a struct with document statistics
  auto stats_struct_type = markdown_writer::StatsType();

  ScalarFunction md_stats_fun("md_stats", {markdown_type}, stats_struct_type,
                              StatsFunction);
  ScalarFunction md_stats_exact_fun("md_stats",
                                    {markdown_type, LogicalType::BOOLEAN},
                                    stats_struct_type, StatsFunction);

  md_stats_fun.SetFallible();
  md_stats_exact_fun.SetFallible();

  ScalarFunctionSet stats_set("md_stats");
  stats_set.AddFunction(md_stats_fun);
  stats_set.AddFunction(md_stats_exact_fun);

  loader.AddFunction(std::move(stats_set)).descriptions = {
    {
      .description = "Calculate document statistics for Markdown content.",
      .examples = {"md_stats('# Heading\nText')"},
      .categories = {"markdown"},
    },
    {
      .description =
        "Calculate document statistics for Markdown content with exact counts.",
      .examples = {"md_stats('# Heading\nText', true)"},
      .categories = {"markdown"},
    },
  };

  ScalarFunction md_extract_section("md_extract_section",
                                    {markdown_type, LogicalType::VARCHAR},
                                    markdown_type, ExtractSectionFunction);
  ScalarFunction md_extract_section_with_subsections(
    "md_extract_section",
    {markdown_type, LogicalType::VARCHAR, LogicalType::BOOLEAN}, markdown_type,
    ExtractSectionFunction);

  ScalarFunctionSet extract_sec_set("md_extract_section");
  md_extract_section.SetFallible();
  md_extract_section_with_subsections.SetFallible();
  extract_sec_set.AddFunction(md_extract_section);
  extract_sec_set.AddFunction(md_extract_section_with_subsections);

  loader.AddFunction(std::move(extract_sec_set)).descriptions = {
    {
      .description = "Extract the content of the section with this ID.",
      .examples = {"md_extract_section('# Intro\nText', 'intro')"},
      .categories = {"markdown"},
    },
    {
      .description = "Extract the content of the section with this ID, "
                     "optionally including its subsections.",
      .examples =
        {"md_extract_section('# Intro\n## Sub\nText', 'intro', true)"},
      .categories = {"markdown"},
    },
  };

  // Register md_section_breadcrumb function
  ScalarFunction md_section_breadcrumb(
    "md_section_breadcrumb", {LogicalType::VARCHAR, LogicalType::VARCHAR},
    LogicalType::VARCHAR,
    [](DataChunk& args, ExpressionState& state, Vector& result) {
      BinaryExecutor::Execute<string_t, string_t, string_t>(
        args.data[0], args.data[1], result, args.size(),
        [&](string_t markdown_str, string_t section_id_str) -> string_t {
          if (markdown_str.GetSize() == 0 || section_id_str.GetSize() == 0) {
            return string_t();
          }

          const std::string breadcrumb = markdown_utils::GenerateBreadcrumb(
            markdown_str.AsView(), section_id_str.AsView());
          return StringVector::AddString(result, breadcrumb);
        });
    });

  loader.AddFunction(std::move(md_section_breadcrumb))
    .descriptions.push_back({
      .description = "The titles from the top-level section down to the "
                     "section with this id in the "
                     "Markdown document, joined by ' > '.",
      .examples = {"md_section_breadcrumb('# Guide\n## Install', 'install')"},
      .categories = {"markdown"},
    });
}

void MarkdownFunctions::RegisterMetadataFunctions(BuiltinFunctions& loader) {
  auto markdown_type = MarkdownTypes::MarkdownType();

  // md_extract_metadata function - extract frontmatter as MAP(VARCHAR, VARCHAR)
  auto map_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
  ScalarFunction md_extract_metadata_fun(
    "md_extract_metadata", {markdown_type}, map_type,
    [](DataChunk& args, ExpressionState&, Vector& result) {
      ForEachMarkdown(
        args, result, "extracting Markdown metadata",
        [&](idx_t row, std::string_view markdown) {
          markdown_writer::WriteStringMap(
            result, row,
            markdown_utils::ExtractMetadata(markdown).custom_fields);
        });
    });

  md_extract_metadata_fun.SetFallible();
  loader.AddFunction(std::move(md_extract_metadata_fun))
    .descriptions.push_back({
      .description = "Extract YAML frontmatter from Markdown text as a MAP.",
      .examples = {"md_extract_metadata('---\ntitle: Test\n---\n# Body')"},
      .categories = {"markdown"},
    });

  // md_extract_frontmatter - the RAW frontmatter block (text between the ---
  // fences) as VARCHAR, NULL when there is no frontmatter. This is the
  // lightweight-markdown / real-YAML seam: pair it with duckdb_yaml (yaml(...)
  // / read_yaml_frontmatter) when you need full YAML fidelity, without markdown
  // itself carrying a YAML parser.
  ScalarFunction md_extract_frontmatter_fun(
    "md_extract_frontmatter", {markdown_type}, LogicalType::VARCHAR,
    [](DataChunk& args, ExpressionState&, Vector& result) {
      ForEachMarkdown(args, result, "extracting Markdown frontmatter",
                      [&](idx_t row, std::string_view markdown) {
                        markdown_writer::WriteOptionalString(
                          result, row,
                          markdown_utils::ExtractRawFrontmatter(markdown));
                      });
    });

  md_extract_frontmatter_fun.SetFallible();
  loader.AddFunction(std::move(md_extract_frontmatter_fun))
    .descriptions.push_back({
      .description =
        "Extract the raw YAML frontmatter text block from Markdown.",
      .examples = {"md_extract_frontmatter('---\ntitle: Test\n---\n# Body')"},
      .categories = {"markdown"},
    });
}

}  // namespace duckdb
