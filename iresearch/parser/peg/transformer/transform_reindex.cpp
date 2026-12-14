#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/reindex_statement.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

// SereneDB extension: REINDEX INDEX [CONCURRENTLY] <name> rebuilds a
// view-backed inverted index from the current source state.
// CONCURRENTLY is accepted and always-on: the rebuild stages invisibly and
// publishes atomically, so it never blocks readers.
unique_ptr<SQLStatement> PEGTransformerFactory::TransformReindexStatement(PEGTransformer &transformer,
                                                                          const string &reindex_kind,
                                                                          const optional<string> &concurrently,
                                                                          unique_ptr<BaseTableRef> table) {
	return make_uniq<ReindexStatement>(table->GetQualifiedName(), concurrently.has_value());
}

} // namespace duckdb
