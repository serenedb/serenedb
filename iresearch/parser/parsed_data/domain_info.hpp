#pragma once

#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_expression.hpp"

namespace duckdb {

struct DomainInfo {
	std::unique_ptr<ParsedExpression> default_value;
	std::vector<std::unique_ptr<Constraint>> constraints;
	idx_t base_domain_oid = 0;

	bool IsNotNull() const;
	void MarkStored();

	std::unique_ptr<DomainInfo> Copy() const;
	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<DomainInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
