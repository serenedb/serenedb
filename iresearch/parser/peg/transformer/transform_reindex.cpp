#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/pragma_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

// SereneDB extension: REINDEX INDEX [CONCURRENTLY] <name> rebuilds a
// view-backed inverted index from the current source state. It lowers to the
// sdb_reindex pragma, whose parameters are the parts of the name as written.
// CONCURRENTLY is accepted and always-on: the rebuild stages invisibly and
// publishes atomically, so it never blocks readers.
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformReindexStatement(PEGTransformer &transformer,
                                                                          const std::string &reindex_kind,
                                                                          const std::optional<std::string> &concurrently,
                                                                          std::unique_ptr<BaseTableRef> table) {
	auto pragma = std::make_unique<PragmaStatement>();
	pragma->info->name = "sdb_reindex";
	for (auto &part : table->GetQualifiedName().Path()) {
		pragma->info->parameters.push_back(ConstantExpression::String(part.GetIdentifierName()));
	}
	return std::move(pragma);
}

} // namespace duckdb
