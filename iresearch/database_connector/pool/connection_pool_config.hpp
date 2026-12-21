#pragma once

#include <cstdint>
#include <algorithm>

#include "iresearch/database_connector/pool/acquire_mode.hpp"
#include "iresearch/utils/number_of_cores.hpp"

namespace dbconnector {
namespace pool {

struct ConnectionPoolConfig {
	AcquireMode acquire_mode = AcquireMode::FORCE;
	uint64_t max_connections = std::clamp<uint64_t>(irs::CountLogicalCores() * 3 / 2, 4, 32);
	uint64_t wait_timeout_millis = 30000;
	bool tl_cache_enabled = false;
	uint64_t max_lifetime_millis = 0;
	uint64_t idle_timeout_millis = 60000;
	bool start_reaper_thread = true;
	std::string health_check_query = "SELECT 1";
};

} // namespace pool
} // namespace dbconnector
