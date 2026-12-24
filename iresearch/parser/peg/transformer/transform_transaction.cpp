#include "iresearch/parser/statement/transaction_statement.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

namespace duckdb {

bool PEGTransformerFactory::TransformStartKeyword(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformBeginKeyword(PEGTransformer &transformer) {
	return false;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformBeginTransaction(PEGTransformer &transformer, const bool &start_or_begin,
                                                 const bool &has_result,
                                                 const std::optional<TransactionIsolationLevel> &isolation_level_clause,
                                                 const std::optional<TransactionModifierType> &read_or_write,
                                                 const bool &has_result_1) {
	// has_result_1 is the optional [NOT] DEFERRABLE clause: only meaningful in PG
	// for SERIALIZABLE READ ONLY (rejected upfront here), so it is a parse-only no-op.
	auto info = std::make_unique<TransactionInfo>(TransactionType::BEGIN_TRANSACTION);
	info->start = start_or_begin;
	if (read_or_write) {
		info->modifier = *read_or_write;
	}
	if (isolation_level_clause) {
		info->isolation_level = *isolation_level_clause;
	}
	return std::make_unique<TransactionStatement>(std::move(info));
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

bool PEGTransformerFactory::TransformChainClause(PEGTransformer &transformer, const bool &chain_or_no_chain) {
	return chain_or_no_chain;
}

bool PEGTransformerFactory::TransformNoChain(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformChain(PEGTransformer &transformer) {
	return true;
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCommitTransaction(PEGTransformer &transformer, const bool &has_result,
                                                  const std::optional<bool> &chain_clause) {
	auto info = std::make_unique<TransactionInfo>(TransactionType::COMMIT);
	info->chain = chain_clause.value_or(false);
	return std::make_unique<TransactionStatement>(std::move(info));
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformRollbackTransaction(PEGTransformer &transformer, const bool &has_result,
                                                    const std::optional<bool> &chain_clause) {
	auto info = std::make_unique<TransactionInfo>(TransactionType::ROLLBACK);
	info->chain = chain_clause.value_or(false);
	return std::make_unique<TransactionStatement>(std::move(info));
}
} // namespace duckdb
