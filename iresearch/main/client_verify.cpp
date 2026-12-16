#include "iresearch/common/fault_points.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/statement/update_statement.hpp"
#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"

namespace duckdb {

//! Swap in a statement produced by verification, carrying over the source text of the statement the user
//! issued - the rewrite is an internal detail, so errors and logging must keep reporting the original query
static void ReplaceStatement(std::unique_ptr<SQLStatement> &statement, std::unique_ptr<SQLStatement> replacement) {
	replacement->query = statement->query;
	statement = std::move(replacement);
}

void ClientContext::StatementVerification(std::unique_ptr<SQLStatement> &statement) {
	SDB_IF_FAILURE("verify_statement_reparse") {
		// ToString() writes identifiers as they were folded when the statement was first parsed, so folding
		// them a second time would corrupt any identifier that was quoted in the original statement
		Parser parser(*this, IdentifierCaseMode::PRESERVE_CASE);
		parser.ParseQuery(statement->ToString());
		// FIXME: these properties don't round-trip in ToString(), so we overwrite them manually
		if (statement->type == StatementType::UPDATE_STATEMENT) {
			// re-apply `prioritize_table_when_binding` (which is normally set during transform)
			parser.statements[0]->Cast<UpdateStatement>().node->prioritize_table_when_binding =
			    statement->Cast<UpdateStatement>().node->prioritize_table_when_binding;
		} else if (statement->type == StatementType::TRANSACTION_STATEMENT) {
			auto &reparsed_transaction_stmt = parser.statements[0]->Cast<TransactionStatement>();
			// re-apply auto rollback
			reparsed_transaction_stmt.info->auto_rollback = statement->Cast<TransactionStatement>().info->auto_rollback;
		}
		ReplaceStatement(statement, std::move(parser.statements[0]));
	}
}

} // namespace duckdb
