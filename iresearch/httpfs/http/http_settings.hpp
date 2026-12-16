#pragma once

namespace duckdb {

struct DBConfig;

struct HTTPSettings {
	static void Initialize(DBConfig &config);
};

} // namespace duckdb
