#pragma once
#include "iresearch/common/string.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {
struct ExtensionRepositoryInfo {
	Identifier name;
	bool repository_is_alias = false;
};
} // namespace duckdb
