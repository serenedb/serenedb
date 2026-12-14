#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/platform.hpp"

#include <absl/strings/match.h>
#include <cstdint>

namespace duckdb {

struct PragmaVersionData : public GlobalTableFunctionState {
	PragmaVersionData() : finished(false) {
	}

	bool finished;
};

static std::unique_ptr<FunctionData> PragmaVersionBind(ClientContext &context, TableFunctionBindInput &input,
                                                  std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("library_version");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("source_id");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("codename");
	return_types.emplace_back(LogicalType::VARCHAR);
	return nullptr;
}

static std::unique_ptr<GlobalTableFunctionState> PragmaVersionInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<PragmaVersionData>();
}

static void PragmaVersionFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<PragmaVersionData>();
	if (data.finished) {
		// finished returning values
		return;
	}
	auto &options = DBConfig::GetConfig(context).options;
	if (options.product_version.empty()) {
		output.data[0].Append(Value(DuckDB::LibraryVersion()));
		output.data[1].Append(Value(DuckDB::SourceID()));
		output.data[2].Append(Value(DuckDB::ReleaseCodename()));
	} else {
		output.data[0].Append(Value(options.product_version));
		output.data[1].Append(options.product_source_id.empty() ? Value() : Value(options.product_source_id));
		output.data[2].Append(Value());
	}

	data.finished = true;
}

void PragmaVersion::RegisterFunction(BuiltinFunctions &set) {
	TableFunction pragma_version("pragma_version", {}, PragmaVersionFunction);
	pragma_version.bind = PragmaVersionBind;
	pragma_version.init_global = PragmaVersionInit;
	set.AddFunction(pragma_version);
}

idx_t DuckDB::StandardVectorSize() {
	return STANDARD_VECTOR_SIZE;
}

const char *DuckDB::SourceID() {
	return DUCKDB_SOURCE_ID;
}

const char *DuckDB::LibraryVersion() {
	return DUCKDB_VERSION;
}

const char *DuckDB::ReleaseCodename() {
	// dev releases have no name
	if (absl::StrContains(DUCKDB_VERSION, "-dev")) {
		return "Development Version";
	}
	if (absl::StartsWith(DUCKDB_VERSION, "v1.2.")) {
		return "Histrionicus";
	}
	if (absl::StartsWith(DUCKDB_VERSION, "v1.3.")) {
		return "Ossivalis";
	}
	if (absl::StartsWith(DUCKDB_VERSION, "v1.4.")) {
		return "Andium";
	}
	if (absl::StartsWith(DUCKDB_VERSION, "v1.5.")) {
		return "Variegata";
	}
	if (absl::StartsWith(DUCKDB_VERSION, "v2.0.")) {
		return "Cyanoptera";
	}
	// add new version names here

	// we should not get here, but let's not fail because of it because tags on forks can be whatever
	return "Unknown Version";
}

std::string DuckDB::Platform() {
	return DuckDBPlatform();
}

struct PragmaPlatformData : public GlobalTableFunctionState {
	PragmaPlatformData() : finished(false) {
	}

	bool finished;
};

static std::unique_ptr<FunctionData> PragmaPlatformBind(ClientContext &context, TableFunctionBindInput &input,
                                                   std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("platform");
	return_types.emplace_back(LogicalType::VARCHAR);
	return nullptr;
}

static std::unique_ptr<GlobalTableFunctionState> PragmaPlatformInit(ClientContext &context, TableFunctionInitInput &input) {
	return std::make_unique<PragmaPlatformData>();
}

static void PragmaPlatformFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<PragmaPlatformData>();
	if (data.finished) {
		// finished returning values
		return;
	}
	output.data[0].Append(Value(DuckDB::Platform()));
	data.finished = true;
}

void PragmaPlatform::RegisterFunction(BuiltinFunctions &set) {
	TableFunction pragma_platform("pragma_platform", {}, PragmaPlatformFunction);
	pragma_platform.bind = PragmaPlatformBind;
	pragma_platform.init_global = PragmaPlatformInit;
	set.AddFunction(pragma_platform);
}

} // namespace duckdb
