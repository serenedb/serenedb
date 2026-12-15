#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

// SereneDB extension: REINDEX INDEX [CONCURRENTLY] <name> rebuilds a
// view-backed inverted index from the current source state.
// CONCURRENTLY is accepted and always-on: the rebuild stages invisibly and
// publishes atomically, so it never blocks readers.
std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformReindexStatement(PEGTransformer &transformer,
                                                                          const std::string &reindex_kind,
                                                                          const std::optional<std::string> &concurrently,
                                                                          std::unique_ptr<BaseTableRef> table) {
	return std::make_unique<ReindexStatement>(table->GetQualifiedName(), concurrently.has_value());
}

} // namespace duckdb
