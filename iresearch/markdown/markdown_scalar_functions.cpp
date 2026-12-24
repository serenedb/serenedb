#include "iresearch/markdown/markdown_scalar_functions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/markdown/markdown_types.hpp"
#include "iresearch/markdown/markdown_utils.hpp"
#include "iresearch/markdown/markdown_vector_writer.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/common/error_data.hpp"

#include <absl/container/btree_map.h>

namespace duckdb {

namespace {

[[noreturn]] void ThrowMarkdownError(const char *action, const std::exception &e) {
	throw InvalidInputException("Error %s: %s", action, ErrorData(e).RawMessage());
}

} // namespace

void MarkdownFunctions::Register(BuiltinFunctions &loader) {
	RegisterValidationFunction(loader);
	RegisterConversionFunctions(loader);
	RegisterMarkdownTypeFunctions(loader);
	RegisterStatsFunctions(loader);
	RegisterMetadataFunctions(loader);
}

void MarkdownFunctions::RegisterValidationFunction(BuiltinFunctions &loader) {
	// md_valid function - validates markdown content
	// Only register VARCHAR version since the md type is a VARCHAR and will auto-cast
	ScalarFunction md_valid_fun("md_valid", {LogicalType::VARCHAR}, LogicalType::BOOLEAN,
	                            [](DataChunk &args, ExpressionState &state, Vector &result) {
		                            auto &input_vector = args.data[0];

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
	        .parameter_names = {"markdown"},
	        .description =
	            "False for an empty string and true for any other: every text is a valid CommonMark document.",
	        .examples = {"md_valid('# Hello')"},
	        .categories = {"markdown"},
	    });
}

void MarkdownFunctions::RegisterConversionFunctions(BuiltinFunctions &loader) {
	const auto markdown_type = MarkdownTypes::MarkdownType();

	// md_to_html function
	ScalarFunction md_to_html_fun(
	    "md_to_html", {markdown_type}, LogicalType::VARCHAR,
	    [](DataChunk &args, ExpressionState &state, Vector &result) {
		    UnaryExecutor::Execute<string_t, string_t>(
		        args.data[0], result, args.size(), [&](string_t md_str) -> string_t {
			        if (md_str.GetSize() == 0) {
				        return string_t();
			        }

			        try {
				        const std::string html_str =
				            markdown_utils::MarkdownToHTML(std::string_view(md_str.GetData(), md_str.GetSize()));
				        return StringVector::AddString(result, html_str.c_str(), html_str.length());
			        } catch (const std::exception &e) {
				        ThrowMarkdownError("converting Markdown to HTML", e);
			        }
		        });
	    });

	// md_to_text function (for FTS)
	ScalarFunction md_to_text_fun(
	    "md_to_text", {markdown_type}, LogicalType::VARCHAR,
	    [](DataChunk &args, ExpressionState &state, Vector &result) {
		    UnaryExecutor::Execute<string_t, string_t>(
		        args.data[0], result, args.size(), [&](string_t md_str) -> string_t {
			        if (md_str.GetSize() == 0) {
				        return string_t();
			        }

			        try {
				        const std::string text_str =
				            markdown_utils::MarkdownToText(std::string_view(md_str.GetData(), md_str.GetSize()));
				        return StringVector::AddString(result, text_str.c_str(), text_str.length());
			        } catch (const std::exception &e) {
				        ThrowMarkdownError("converting Markdown to text", e);
			        }
		        });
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
	        .parameter_names = {"markdown"},
	        .description = "Convert Markdown text to HTML.",
	        .examples = {"md_to_html('# Title')"},
	        .categories = {"markdown"},
	    });
	loader.AddFunction(std::move(md_to_text_fun))
	    .descriptions.push_back({
	        .parameter_names = {"markdown"},
	        .description = "Convert Markdown text to plain text.",
	        .examples = {"md_to_text('# Title')"},
	        .categories = {"markdown"},
	    });
}

void MarkdownFunctions::RegisterMarkdownTypeFunctions(BuiltinFunctions &loader) {
	auto markdown_type = MarkdownTypes::MarkdownType();

	// value_to_md function (convert any value to Markdown)
	ScalarFunction value_to_md_fun("value_to_md", {LogicalType::ANY}, markdown_type,
	                               [](DataChunk &args, ExpressionState &state, Vector &result) {
		                               const auto count = args.size();
		                               Vector text(LogicalType::VARCHAR, count);
		                               VectorOperations::DefaultCast(args.data[0], text, count);
		                               UnifiedVectorFormat texts;
		                               text.ToUnifiedFormat(texts);
		                               const auto data = UnifiedVectorFormat::GetData<string_t>(texts);
		                               result.SetVectorType(VectorType::FLAT_VECTOR);
		                               StringVector::AddHeapReference(result, text);
		                               auto result_data = FlatVector::GetDataMutable<string_t>(result);
		                               for (idx_t row = 0; row < count; row++) {
			                               const auto idx = texts.sel->get_index(row);
			                               result_data[row] = texts.validity.RowIsValid(idx) ? data[idx] : string_t();
		                               }
	                               });

	loader.AddFunction(std::move(value_to_md_fun))
	    .descriptions.push_back({
	        .parameter_names = {"val"},
	        .description = "Convert any value to a Markdown formatted string.",
	        .examples = {"value_to_md(42)"},
	        .categories = {"markdown"},
	    });
}

namespace {

// `has_exact_arg` says whether this is the two-argument overload. The flag is
// read per row, so a non-constant expression works. Both overloads use DuckDB's
// default null handling, so a NULL in either argument yields a NULL struct
// without the function running at all; the IsNull guard below is belt and
// braces for the paths that do not fold.
void ExecuteStats(DataChunk &args, Vector &result, bool has_exact_arg) {
	const auto count = args.size();
	UnifiedVectorFormat markdowns;
	UnifiedVectorFormat exacts;
	args.data[0].ToUnifiedFormat(markdowns);
	if (has_exact_arg) {
		args.data[1].ToUnifiedFormat(exacts);
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (idx_t row = 0; row < count; row++) {
		try {
			const auto idx = markdowns.sel->get_index(row);
			if (!markdowns.validity.RowIsValid(idx)) {
				FlatVector::SetNull(result, row, true);
				continue;
			}

			bool exact = false;
			if (has_exact_arg) {
				const auto exact_idx = exacts.sel->get_index(row);
				exact = exacts.validity.RowIsValid(exact_idx) && UnifiedVectorFormat::GetData<bool>(exacts)[exact_idx];
			}

			const auto md_str = UnifiedVectorFormat::GetData<string_t>(markdowns)[idx].AsView();
			markdown_writer::WriteStats(result, row, markdown_utils::CalculateStats(md_str, exact));
		} catch (const std::exception &e) {
			ThrowMarkdownError("computing Markdown stats", e);
		}
	}
}

void ExtractSectionFunction(DataChunk &args, ExpressionState &, Vector &result) {
	const auto count = args.size();
	const bool has_include = args.ColumnCount() == 3;
	UnifiedVectorFormat markdowns;
	UnifiedVectorFormat section_ids;
	UnifiedVectorFormat include_subsections;
	args.data[0].ToUnifiedFormat(markdowns);
	args.data[1].ToUnifiedFormat(section_ids);
	if (has_include) {
		args.data[2].ToUnifiedFormat(include_subsections);
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);

	for (idx_t row = 0; row < count; row++) {
		const auto markdown_idx = markdowns.sel->get_index(row);
		const auto section_idx = section_ids.sel->get_index(row);
		if (!markdowns.validity.RowIsValid(markdown_idx) || !section_ids.validity.RowIsValid(section_idx)) {
			markdown_writer::WriteNull(result, row);
			continue;
		}

		const auto markdown_str = UnifiedVectorFormat::GetData<string_t>(markdowns)[markdown_idx].AsView();
		const auto section_id_str = UnifiedVectorFormat::GetData<string_t>(section_ids)[section_idx].AsView();
		bool include = false;
		if (has_include) {
			const auto include_idx = include_subsections.sel->get_index(row);
			include = include_subsections.validity.RowIsValid(include_idx) &&
			          UnifiedVectorFormat::GetData<bool>(include_subsections)[include_idx];
		}

		if (markdown_str.empty() || section_id_str.empty()) {
			markdown_writer::WriteString(result, row, std::string_view());
			continue;
		}

		try {
			markdown_writer::WriteString(result, row,
			                             markdown_utils::ExtractSection(markdown_str, section_id_str, include));
		} catch (const std::exception &e) {
			ThrowMarkdownError("extracting a Markdown section", e);
		}
	}
}

} // namespace

void MarkdownFunctions::RegisterStatsFunctions(BuiltinFunctions &loader) {
	auto markdown_type = MarkdownTypes::MarkdownType();

	// md_stats function - returns a struct with document statistics
	auto stats_struct_type = markdown_writer::StatsType();

	ScalarFunction md_stats_fun(
	    "md_stats", {markdown_type}, stats_struct_type,
	    [](DataChunk &args, ExpressionState &state, Vector &result) { ExecuteStats(args, result, false); });

	ScalarFunction md_stats_exact_fun(
	    "md_stats", {markdown_type, LogicalType::BOOLEAN}, stats_struct_type,
	    [](DataChunk &args, ExpressionState &state, Vector &result) { ExecuteStats(args, result, true); });

	md_stats_fun.SetFallible();
	md_stats_exact_fun.SetFallible();

	ScalarFunctionSet stats_set("md_stats");
	stats_set.AddFunction(md_stats_fun);
	stats_set.AddFunction(md_stats_exact_fun);

	loader.AddFunction(std::move(stats_set)).descriptions = {
	    {
	        .parameter_names = {"markdown"},
	        .description = "Calculate document statistics for Markdown content.",
	        .examples = {"md_stats('# Heading\nText')"},
	        .categories = {"markdown"},
	    },
	    {
	        .parameter_names = {"markdown", "exact"},
	        .description = "Calculate document statistics for Markdown content with exact counts.",
	        .examples = {"md_stats('# Heading\nText', true)"},
	        .categories = {"markdown"},
	    },
	};

	ScalarFunction md_extract_section("md_extract_section", {markdown_type, LogicalType::VARCHAR}, markdown_type,
	                                  ExtractSectionFunction);
	ScalarFunction md_extract_section_with_subsections("md_extract_section",
	                                                   {markdown_type, LogicalType::VARCHAR, LogicalType::BOOLEAN},
	                                                   markdown_type, ExtractSectionFunction);

	ScalarFunctionSet extract_sec_set("md_extract_section");
	md_extract_section.SetFallible();
	md_extract_section_with_subsections.SetFallible();
	extract_sec_set.AddFunction(md_extract_section);
	extract_sec_set.AddFunction(md_extract_section_with_subsections);

	loader.AddFunction(std::move(extract_sec_set)).descriptions = {
	    {
	        .parameter_names = {"markdown", "section_id"},
	        .description = "Extract the content of the section with this ID.",
	        .examples = {"md_extract_section('# Intro\nText', 'intro')"},
	        .categories = {"markdown"},
	    },
	    {
	        .parameter_names = {"markdown", "section_id", "include_subsections"},
	        .description = "Extract the content of the section with this ID, optionally including its subsections.",
	        .examples = {"md_extract_section('# Intro\n## Sub\nText', 'intro', true)"},
	        .categories = {"markdown"},
	    },
	};

	// Register md_section_breadcrumb function
	ScalarFunction md_section_breadcrumb(
	    "md_section_breadcrumb", {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	    [](DataChunk &args, ExpressionState &state, Vector &result) {
		    BinaryExecutor::Execute<string_t, string_t, string_t>(
		        args.data[0], args.data[1], result, args.size(),
		        [&](string_t markdown_str, string_t section_id_str) -> string_t {
			        if (markdown_str.GetSize() == 0 || section_id_str.GetSize() == 0) {
				        return string_t();
			        }

			        const std::string breadcrumb =
			            markdown_utils::GenerateBreadcrumb(markdown_str.AsView(), section_id_str.AsView());
			        return StringVector::AddString(result, breadcrumb);
		        });
	    });

	loader.AddFunction(std::move(md_section_breadcrumb))
	    .descriptions.push_back({
	        .parameter_names = {"markdown", "section_id"},
	        .description = "The titles from the top-level section down to the section with this id in the "
	                       "Markdown document, joined by ' > '.",
	        .examples = {"md_section_breadcrumb('# Guide\n## Install', 'install')"},
	        .categories = {"markdown"},
	    });
}

void MarkdownFunctions::RegisterMetadataFunctions(BuiltinFunctions &loader) {
	auto markdown_type = MarkdownTypes::MarkdownType();

	// md_extract_metadata function - extract frontmatter as MAP(VARCHAR, VARCHAR)
	auto map_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
	ScalarFunction md_extract_metadata_fun(
	    "md_extract_metadata", {markdown_type}, map_type, [](DataChunk &args, ExpressionState &state, Vector &result) {
		    const auto count = args.size();
		    UnifiedVectorFormat markdowns;
		    args.data[0].ToUnifiedFormat(markdowns);
		    result.SetVectorType(VectorType::FLAT_VECTOR);
		    const absl::btree_map<std::string, std::string> no_fields;

		    for (idx_t row = 0; row < count; row++) {
			    const auto idx = markdowns.sel->get_index(row);
			    if (!markdowns.validity.RowIsValid(idx)) {
				    markdown_writer::WriteStringMap(result, row, no_fields);
				    continue;
			    }

			    const auto md_str = UnifiedVectorFormat::GetData<string_t>(markdowns)[idx].AsView();
			    if (md_str.empty()) {
				    markdown_writer::WriteStringMap(result, row, no_fields);
				    continue;
			    }

			    try {
				    markdown_writer::WriteStringMap(result, row, markdown_utils::ExtractMetadata(md_str).custom_fields);
			    } catch (const std::exception &e) {
				    ThrowMarkdownError("extracting Markdown metadata", e);
			    }
		    }
	    });

	md_extract_metadata_fun.SetFallible();
	loader.AddFunction(std::move(md_extract_metadata_fun))
	    .descriptions.push_back({
	        .parameter_names = {"markdown"},
	        .description = "Extract YAML frontmatter from Markdown text as a MAP.",
	        .examples = {"md_extract_metadata('---\ntitle: Test\n---\n# Body')"},
	        .categories = {"markdown"},
	    });

	// md_extract_frontmatter - the RAW frontmatter block (text between the --- fences) as VARCHAR,
	// NULL when there is no frontmatter. This is the lightweight-markdown / real-YAML seam: pair it
	// with duckdb_yaml (yaml(...) / read_yaml_frontmatter) when you need full YAML fidelity, without
	// markdown itself carrying a YAML parser.
	ScalarFunction md_extract_frontmatter_fun(
	    "md_extract_frontmatter", {markdown_type}, LogicalType::VARCHAR,
	    [](DataChunk &args, ExpressionState &state, Vector &result) {
		    const auto count = args.size();
		    UnifiedVectorFormat markdowns;
		    args.data[0].ToUnifiedFormat(markdowns);
		    result.SetVectorType(VectorType::FLAT_VECTOR);

		    for (idx_t row = 0; row < count; row++) {
			    const auto idx = markdowns.sel->get_index(row);
			    if (!markdowns.validity.RowIsValid(idx)) {
				    markdown_writer::WriteNull(result, row);
				    continue;
			    }

			    try {
				    markdown_writer::WriteOptionalString(
				        result, row,
				        markdown_utils::ExtractRawFrontmatter(
				            UnifiedVectorFormat::GetData<string_t>(markdowns)[idx].AsView()));
			    } catch (const std::exception &e) {
				    ThrowMarkdownError("extracting Markdown frontmatter", e);
			    }
		    }
	    });

	md_extract_frontmatter_fun.SetFallible();
	loader.AddFunction(std::move(md_extract_frontmatter_fun))
	    .descriptions.push_back({
	        .parameter_names = {"markdown"},
	        .description = "Extract the raw YAML frontmatter text block from Markdown.",
	        .examples = {"md_extract_frontmatter('---\ntitle: Test\n---\n# Body')"},
	        .categories = {"markdown"},
	    });
}

} // namespace duckdb
