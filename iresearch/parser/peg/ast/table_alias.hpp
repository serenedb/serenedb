#pragma once
#include "iresearch/common/common.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct TableAlias {
	Identifier name;
	std::vector<Identifier> column_name_alias;
};
} // namespace duckdb
