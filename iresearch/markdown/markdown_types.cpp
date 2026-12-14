#include "iresearch/markdown/markdown_types.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/markdown/markdown_utils.hpp"
#include "iresearch/markdown/md_block_functions.hpp"
#include "iresearch/markdown/md_block_vocabulary.hpp"
#include "iresearch/function/cast/default_casts.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/operator/cast_operators.hpp"

namespace duckdb {

using Vocab = MdBlockVocabulary;

//===--------------------------------------------------------------------===//
// Markdown Type Definition
//===--------------------------------------------------------------------===//

LogicalType MarkdownTypes::MarkdownType() {
	// One alias per type: the second call REPLACED the first, so this type's alias
	// has always been "md" rather than "markdown" (verified: typeof('x'::markdown)
	// returns md). Both names still resolve, because each is registered as a type
	// name separately -- the alias only decides what typeof() prints. Kept as `md`
	// to preserve that observable behaviour; changing it is a separate decision.
	return LogicalType(LogicalType::VARCHAR).WithAlias("md");
}

//===--------------------------------------------------------------------===//
// Duck Block Type Definition (Unified Block/Inline)
//===--------------------------------------------------------------------===//

LogicalType MarkdownTypes::MdBlockType() {
	// Create the STRUCT type for md_block - unified block/inline representation
	// STRUCT(kind VARCHAR, element_type VARCHAR, content VARCHAR, level INTEGER,
	//        encoding VARCHAR, attributes MAP(VARCHAR, VARCHAR), element_order INTEGER)
	// Note: This type is defined by md_block_utils extension; we just use the shape
	child_list_t<LogicalType> struct_children;
	struct_children.push_back(std::make_pair("kind", LogicalType::VARCHAR));         // 'block' or 'inline'
	struct_children.push_back(std::make_pair("element_type", LogicalType::VARCHAR)); // 'heading', 'bold', etc.
	struct_children.push_back(std::make_pair("content", LogicalType::VARCHAR));
	struct_children.push_back(std::make_pair("level", LogicalType::INTEGER));
	struct_children.push_back(std::make_pair("encoding", LogicalType::VARCHAR));
	struct_children.push_back(std::make_pair("attributes", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)));
	struct_children.push_back(std::make_pair("element_order", LogicalType::INTEGER));

	return LogicalType::STRUCT(std::move(struct_children));
}

static bool IsMarkdownType(const LogicalType &t) {
	return t.id() == LogicalTypeId::VARCHAR && t.HasAlias() && (t.GetAlias() == "markdown" || t.GetAlias() == "md");
}

//===--------------------------------------------------------------------===//
// Markdown Cast Functions
//===--------------------------------------------------------------------===//

static bool MarkdownToHTMLCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	bool success = true;
	UnaryExecutor::Execute<string_t, string_t>(source, result, count, [&](string_t md_str) -> std::optional<string_t> {
		if (md_str.GetSize() == 0) {
			return string_t();
		}

		try {
			const std::string html_str = markdown_utils::MarkdownToHTML(md_str.AsView());
			return StringVector::AddString(result, html_str.c_str(), html_str.length());
		} catch (const std::exception &e) {
			if (success) {
				HandleCastError::AssignError(
				    absl::StrCat("Error converting Markdown to HTML: ", ErrorData(e).RawMessage()), parameters);
				success = false;
			}
			return std::nullopt;
		}
	});

	return success;
}

static bool MarkdownToTextCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	bool success = true;
	UnaryExecutor::Execute<string_t, string_t>(source, result, count, [&](string_t md_str) -> std::optional<string_t> {
		if (md_str.GetSize() == 0) {
			return string_t();
		}

		try {
			const std::string text_str = markdown_utils::MarkdownToText(md_str.AsView());
			return StringVector::AddString(result, text_str.c_str(), text_str.length());
		} catch (const std::exception &e) {
			if (success) {
				HandleCastError::AssignError(
				    absl::StrCat("Error converting Markdown to text: ", ErrorData(e).RawMessage()), parameters);
				success = false;
			}
			return std::nullopt;
		}
	});

	return success;
}

//===--------------------------------------------------------------------===//
// List-to-Markdown Cast Functions
//===--------------------------------------------------------------------===//

static bool MdBlockListToMarkdownCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	MdBlockFunctions::RenderMdBlockLists(source, result, count);
	return true;
}

//===--------------------------------------------------------------------===//
// md_block 6.4: accepting the widened shape
//===--------------------------------------------------------------------===//

// The one accepted widened shape: md_block plus a trailing `filename VARCHAR`,
// exactly. Registration and shape supplied by md_block_utils, who own the spec.
static LogicalType MdBlockWithFilenameType() {
	auto children = StructType::GetChildTypes(MarkdownTypes::MdBlockType());
	children.push_back(std::make_pair(Vocab::FIELD_FILENAME, LogicalType::VARCHAR));
	return LogicalType::STRUCT(std::move(children));
}

// Hands back DuckDB's own default cast for the pair, so the cast IS the standard
// name-based struct cast: it matches children by name and skips a source child the
// target lacks, which drops `filename`. Consumers do not widen to read it.
//
// The only thing refusing the implicit path is the child-count rule in
// cast_rules.cpp, and the binder consults registered casts before that rule --
// which is why registering it at all is what makes the shape bind.
static BoundCastInfo BindDefaultMdBlockCast(BindCastInput &input, const LogicalType &source,
                                            const LogicalType &target) {
	return DefaultCasts::GetDefaultCastFunction(input, source, target);
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

void MarkdownTypes::Register(ExtensionLoader &loader) {
	// Get the Markdown type
	const auto markdown_type = MarkdownType();

	// Register the Markdown type alias in the catalog
	loader.RegisterType("markdown", markdown_type);
	loader.RegisterType("md", markdown_type);

	// Register Markdown<->VARCHAR cast functions (isomorphic - raw markdown)
	loader.RegisterCastFunction(LogicalType(LogicalTypeId::VARCHAR), markdown_type, DefaultCasts::ReinterpretCast,
	                            0); // Implicit cast cost 0
	loader.RegisterCastFunction(markdown_type, LogicalType(LogicalTypeId::VARCHAR), DefaultCasts::ReinterpretCast,
	                            0); // Implicit cast cost 0

	// Note: md_block type is owned by md_block_utils extension
	// We use the shape but don't register the type name

	// Register LIST(md_block shape) -> markdown cast
	const auto md_block_type = MdBlockType();
	const auto md_block_list_type = LogicalType::LIST(md_block_type);
	loader.RegisterCastFunction(md_block_list_type, markdown_type, MdBlockListToMarkdownCast, 1);

	// Accept the 6.4 widened shape wherever a md_block is taken. Both registrations
	// are needed and neither is reached through the other by the implicit-cost rule:
	// the LIST one covers LIST(md_block) parameters (md_blocks_to_md,
	// md_blocks_to_sections), the struct one covers functions taking a bare block
	// (md_block_to_md).
	//
	// Cost 10: positive so it never beats an exact 7-field match, small so it beats
	// any to-VARCHAR fallback. Checked before adopting it that nothing here is
	// overloaded on its block argument -- each of the three takes exactly one
	// signature -- which is the condition that makes a single cost safe.
	const auto md_block_with_filename = MdBlockWithFilenameType();
	loader.RegisterCastFunction(md_block_with_filename, md_block_type, BindDefaultMdBlockCast, 10);
	loader.RegisterCastFunction(LogicalType::LIST(md_block_with_filename), md_block_list_type, BindDefaultMdBlockCast,
	                            10);
}

} // namespace duckdb
