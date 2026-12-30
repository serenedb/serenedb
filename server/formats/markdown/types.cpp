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

#include "server/formats/markdown/types.hpp"

#include "iresearch/types/cast/default.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/function/scalar/markdown/block_functions.hpp"
#include "server/function/scalar/markdown/block_vocabulary.hpp"

namespace duckdb {

using Vocab = MdBlockVocabulary;

//===--------------------------------------------------------------------===//
// Markdown Type Definition
//===--------------------------------------------------------------------===//

LogicalType MarkdownTypes::MarkdownType() {
  static const auto type =
    LogicalType::Builtin(LogicalType::VARCHAR, irs::pg::kSdbMarkdown, "md");
  return type;
}

//===--------------------------------------------------------------------===//
// Duck Block Type Definition (Unified Block/Inline)
//===--------------------------------------------------------------------===//

LogicalType MarkdownTypes::MdBlockType() {
  // Create the STRUCT type for md_block - unified block/inline representation
  // STRUCT(kind VARCHAR, element_type VARCHAR, content VARCHAR, level INTEGER,
  //        encoding VARCHAR, attributes MAP(VARCHAR, VARCHAR), element_order
  //        INTEGER)
  // Note: This type is defined by md_block_utils extension; we just use the
  // shape
  child_list_t<LogicalType> struct_children;
  struct_children.push_back(
    std::make_pair("kind", LogicalType::VARCHAR));  // 'block' or 'inline'
  struct_children.push_back(std::make_pair(
    "element_type", LogicalType::VARCHAR));  // 'heading', 'bold', etc.
  struct_children.push_back(std::make_pair("content", LogicalType::VARCHAR));
  struct_children.push_back(std::make_pair("level", LogicalType::INTEGER));
  struct_children.push_back(std::make_pair("encoding", LogicalType::VARCHAR));
  struct_children.push_back(std::make_pair(
    "attributes",
    LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)));
  struct_children.push_back(
    std::make_pair("element_order", LogicalType::INTEGER));

  return LogicalType::STRUCT(std::move(struct_children));
}

//===--------------------------------------------------------------------===//
// Markdown Cast Functions
//===--------------------------------------------------------------------===//

static bool MdBlockListToMarkdownCast(Vector& source, Vector& result,
                                      idx_t count, CastParameters& parameters) {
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
  children.push_back(
    std::make_pair(Vocab::FIELD_FILENAME, LogicalType::VARCHAR));
  return LogicalType::STRUCT(std::move(children));
}

// Hands back DuckDB's own default cast for the pair, so the cast IS the
// standard name-based struct cast: it matches children by name and skips a
// source child the target lacks, which drops `filename`. Consumers do not widen
// to read it.
//
// The only thing refusing the implicit path is the child-count rule in
// cast_rules.cpp, and the binder consults registered casts before that rule --
// which is why registering it at all is what makes the shape bind.
static BoundCastInfo BindDefaultMdBlockCast(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  return DefaultCasts::GetDefaultCastFunction(input, source, target);
}

//===--------------------------------------------------------------------===//
// Registration
//===--------------------------------------------------------------------===//

void MarkdownTypes::Register(BuiltinFunctions& loader) {
  const auto markdown_type = MarkdownType();
  loader.AddType("md", markdown_type, irs::pg::kSdbMarkdown);
  loader.AddType("markdown", markdown_type, irs::pg::kSdbTypeAliases + 38);

  // Register Markdown<->VARCHAR cast functions (isomorphic - raw markdown)
  loader.AddCastFunction(LogicalType(LogicalTypeId::VARCHAR), markdown_type,
                         DefaultCasts::ReinterpretCast,
                         0);  // Implicit cast cost 0
  loader.AddCastFunction(markdown_type, LogicalType(LogicalTypeId::VARCHAR),
                         DefaultCasts::ReinterpretCast,
                         0);  // Implicit cast cost 0

  // Note: md_block type is owned by md_block_utils extension
  // We use the shape but don't register the type name

  // Register LIST(md_block shape) -> markdown cast
  const auto md_block_type = MdBlockType();
  const auto md_block_list_type = LogicalType::LIST(md_block_type);
  loader.AddCastFunction(md_block_list_type, markdown_type,
                         MdBlockListToMarkdownCast, 1);

  // Accept the 6.4 widened shape wherever a md_block is taken. Both
  // registrations are needed and neither is reached through the other by the
  // implicit-cost rule: the LIST one covers LIST(md_block) parameters
  // (md_blocks_to_md, md_blocks_to_sections), the struct one covers functions
  // taking a bare block (md_block_to_md).
  //
  // Cost 10: positive so it never beats an exact 7-field match, small so it
  // beats any to-VARCHAR fallback. Checked before adopting it that nothing here
  // is overloaded on its block argument -- each of the three takes exactly one
  // signature -- which is the condition that makes a single cost safe.
  const auto md_block_with_filename = MdBlockWithFilenameType();
  loader.AddCastFunction(md_block_with_filename, md_block_type,
                         BindDefaultMdBlockCast, 10);
  loader.AddCastFunction(LogicalType::LIST(md_block_with_filename),
                         md_block_list_type, BindDefaultMdBlockCast, 10);
}

}  // namespace duckdb
