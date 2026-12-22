#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class CheckpointStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::CHECKPOINT_STATEMENT;

public:
	CheckpointStatement(bool force, Identifier database);

	bool force;
	Identifier database;

protected:
	CheckpointStatement(const CheckpointStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
