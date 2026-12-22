#include "server/function/table/listing_function.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/database/config.hpp"

namespace duckdb {
namespace {

constexpr std::tuple USER_AGENT_COLUMNS {
    Col {"user_agent", [](ClientContext &context, auto &) { return DBConfig::GetConfig(context).UserAgent(); }},
};

} // namespace

void PragmaUserAgent::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(ListingFunction<USER_AGENT_COLUMNS, ListOneRow>("pragma_user_agent"));
}

} // namespace duckdb
