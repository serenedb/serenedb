//===----------------------------------------------------------------------===//
//                         DuckDB
//
// shell_docs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/typedefs.hpp"
#include <string>
#include <vector>

#include <functional>

namespace duckdb {
class DatabaseInstance;
} // namespace duckdb

namespace duckdb_shell {

struct DocsRequest {
	std::vector<std::string> args;
	duckdb::idx_t width = 80;
	bool color = false;
	bool interactive = false;
	duckdb::DatabaseInstance *instance = nullptr;
};

struct DocsCompletion {
	std::string text;
	std::string label;
	bool selected = false;
};

struct DocsBackend {
	std::function<bool(const DocsRequest &request, std::string &out)> run;
	std::function<std::vector<DocsCompletion>(duckdb::DatabaseInstance *instance, const std::string &argument)>
	    complete;
	std::function<bool()> offered;
};

void RegisterDocsBackend(DocsBackend backend);

bool DocsCompletions(const char *line, duckdb::idx_t length, duckdb::idx_t &argument_start,
                     std::vector<DocsCompletion> &completions);

} // namespace duckdb_shell
