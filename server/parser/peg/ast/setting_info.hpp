#pragma once

#include "server/session/settings/set_scope.hpp"
#include <string>

#include "iresearch/types/identifier.hpp"
namespace duckdb {

struct SettingInfo {
	Identifier name;
	SetScope scope = SetScope::AUTOMATIC; // Default value is defined here
};

} // namespace duckdb
