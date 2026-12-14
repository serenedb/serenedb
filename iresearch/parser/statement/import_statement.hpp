#pragma once

#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class ImportStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::IMPORT_STATEMENT;

public:
	explicit ImportStatement(string directory);

	string directory;

protected:
	ImportStatement(const ImportStatement &other);

public:
	unique_ptr<SQLStatement> Copy() const override;
	string ToString() const override;
};

} // namespace duckdb
