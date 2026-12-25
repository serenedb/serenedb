#include "iresearch/parser/statement/transaction_statement.hpp"

namespace duckdb {

TransactionStatement::TransactionStatement(std::unique_ptr<TransactionInfo> info)
    : SQLStatement(StatementType::TRANSACTION_STATEMENT), info(std::move(info)) {
}

TransactionStatement::TransactionStatement(const TransactionStatement &other)
    : SQLStatement(other), info(other.info->Copy()) {
}

std::unique_ptr<SQLStatement> TransactionStatement::Copy() const {
	return std::unique_ptr<TransactionStatement>(new TransactionStatement(*this));
}

std::string TransactionStatement::ToString() const {
	return info->ToString();
}

} // namespace duckdb
