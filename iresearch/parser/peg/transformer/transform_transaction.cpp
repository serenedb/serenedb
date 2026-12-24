#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformBeginTransaction(PEGTransformer &transformer, const bool &has_result,
                                                 const std::optional<TransactionIsolationLevel> &isolation_level_clause,
                                                 const std::optional<TransactionModifierType> &read_or_write,
                                                 const std::optional<bool> &deferrable_clause) {
	return std::make_unique<TransactionStatement>(TransactionInfo {
	    .type = TransactionType::BEGIN_TRANSACTION,
	    .modifier = read_or_write.value_or(TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER),
	    .isolation_level = isolation_level_clause.value_or(TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION),
	    .deferrable = deferrable_clause,
	});
}

bool PEGTransformerFactory::TransformDeferrable(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformNotDeferrable(PEGTransformer &transformer) {
	return false;
}

// IsolationLevelClause <- 'ISOLATION' 'LEVEL' IsolationLevel
TransactionIsolationLevel
PEGTransformerFactory::TransformIsolationLevelClause(PEGTransformer &transformer,
                                                     const TransactionIsolationLevel &isolation_level) {
	return isolation_level;
}

TransactionIsolationLevel PEGTransformerFactory::TransformReadCommitted(PEGTransformer &transformer) {
	return TransactionIsolationLevel::READ_COMMITTED;
}

TransactionIsolationLevel PEGTransformerFactory::TransformReadUncommitted(PEGTransformer &transformer) {
	return TransactionIsolationLevel::READ_UNCOMMITTED;
}

TransactionIsolationLevel PEGTransformerFactory::TransformRepeatableRead(PEGTransformer &transformer) {
	return TransactionIsolationLevel::REPEATABLE_READ;
}

TransactionIsolationLevel PEGTransformerFactory::TransformSerializable(PEGTransformer &transformer) {
	return TransactionIsolationLevel::SERIALIZABLE;
}

TransactionModifierType
PEGTransformerFactory::TransformReadOrWrite(PEGTransformer &transformer,
                                            const TransactionModifierType &read_only_or_read_write) {
	return read_only_or_read_write;
}

TransactionModifierType PEGTransformerFactory::TransformReadOnly(PEGTransformer &transformer) {
	return TransactionModifierType::TRANSACTION_READ_ONLY;
}

TransactionModifierType PEGTransformerFactory::TransformReadWrite(PEGTransformer &transformer) {
	return TransactionModifierType::TRANSACTION_READ_WRITE;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCommitTransaction(PEGTransformer &transformer,
                                                                           const bool &has_result,
                                                                           const bool &has_result_1) {
	// has_result_1 is the optional AND [NO] CHAIN clause: serenedb commits without
	// re-opening, so it is a parse-only no-op (matches PG for non-chained callers).
	return std::make_unique<TransactionStatement>(TransactionInfo {.type = TransactionType::COMMIT});
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformRollbackTransaction(PEGTransformer &transformer,
                                                                             const bool &has_result,
                                                                             const bool &has_result_1) {
	// has_result_1 is the optional AND [NO] CHAIN clause: parse-only no-op.
	return std::make_unique<TransactionStatement>(TransactionInfo {.type = TransactionType::ROLLBACK});
}
} // namespace duckdb
