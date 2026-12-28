#pragma once
#include "iresearch/common/common.hpp"

#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/tableref.hpp"

#include <optional>

namespace duckdb {
struct TableAlias {
	Identifier name;
	std::vector<Identifier> column_name_alias;
};

inline void SetTableAlias(TableRef &ref, std::optional<TableAlias> alias) {
	if (alias) {
		ref.alias = std::move(alias->name);
		ref.column_name_alias = std::move(alias->column_name_alias);
	}
}
} // namespace duckdb
