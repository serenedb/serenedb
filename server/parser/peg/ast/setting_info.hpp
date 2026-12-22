#pragma once

#include "iresearch/common/enums/set_scope.hpp"
#include <string>

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct SettingInfo {
	Identifier name;
	SetScope scope = SetScope::AUTOMATIC; // Default value is defined here
};

} // namespace duckdb
