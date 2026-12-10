#pragma once

#include "iresearch/common/enums/set_scope.hpp"
#include "iresearch/common/string.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct SettingInfo {
	Identifier name;
	SetScope scope = SetScope::AUTOMATIC; // Default value is defined here
};

} // namespace duckdb
