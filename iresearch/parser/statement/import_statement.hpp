#pragma once

#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class ImportStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::IMPORT_STATEMENT;

public:
	explicit ImportStatement(std::string directory);

	std::string directory;

protected:
	ImportStatement(const ImportStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
