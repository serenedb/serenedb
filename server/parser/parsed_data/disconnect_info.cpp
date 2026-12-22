#include "iresearch/parser/parsed_data/disconnect_info.hpp"

namespace duckdb {

std::unique_ptr<DisconnectInfo> DisconnectInfo::Copy() const {
	return std::make_unique<DisconnectInfo>();
}

std::string DisconnectInfo::ToString() const {
	return "DISCONNECT;";
}

} // namespace duckdb
