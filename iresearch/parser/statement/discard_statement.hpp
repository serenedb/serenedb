#pragma once

#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

enum class DiscardTarget : uint8_t { ALL = 0, PLANS = 1, SEQUENCES = 2, TEMP = 3 };

class DiscardStatement : public SQLStatement {
public:
	static constexpr const StatementType TYPE = StatementType::DISCARD_STATEMENT;

public:
	explicit DiscardStatement(DiscardTarget target);

	DiscardTarget target;

protected:
	DiscardStatement(const DiscardStatement &other);

public:
	std::unique_ptr<SQLStatement> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
