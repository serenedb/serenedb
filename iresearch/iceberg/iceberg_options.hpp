#pragma once

#include <string>
#include <optional>
#include "iresearch/common/named_parameter_map.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_lookup.hpp"

namespace duckdb {

// The Iceberg format version used when creating a new table without an explicit
// 'format-version' property. Valid values are 2 and 3. Version 1 is not supported
// for writing (NotImplementedException); anything outside [2, 3] is rejected
// (InvalidConfigurationException).
static constexpr uint64_t DEFAULT_ICEBERG_FORMAT_VERSION = 2;
// The highest Iceberg format version this extension can read and write
static constexpr int32_t MAX_ICEBERG_FORMAT_VERSION = 3;

static constexpr int64_t DEFAULT_METADATA_LOG_CLOCK_SKEW_MS = 0;

// Explicit '?' opts into version guessing for one call. Omitted versions require
// unsafe_enable_version_guessing before globbing. The lexicographically greatest
// metadata filename is selected, which may violate ACID constraints.
static std::string UNKNOWN_TABLE_VERSION = "?";

// First arg is version string, arg is either empty or ".gz" if gzip
// Allows for both "v###.gz.metadata.json" and "###.metadata.json" styles
static std::string DEFAULT_TABLE_VERSION_FORMAT = "v%s%s.metadata.json,%s%s.metadata.json";

// This isn't explicitly in the standard, but is a commonly used technique
static std::string DEFAULT_VERSION_HINT_FILE = "version-hint.text";

// By default we will use the unknown version behavior mentioned above
static std::string DEFAULT_TABLE_VERSION = UNKNOWN_TABLE_VERSION;

struct IcebergOptions {
public:
	IcebergOptions();
	IcebergOptions(named_argument_map_t &named_parameters);
	IcebergOptions(const IcebergOptions &) = default;
	IcebergOptions &operator=(const IcebergOptions &other);

public:
	bool allow_moved_paths = false;
	std::string metadata_compression_codec = "none";
	bool infer_schema = true;
	std::string table_version = DEFAULT_TABLE_VERSION;
	bool version_explicitly_set = false;
	std::string version_name_format = DEFAULT_TABLE_VERSION_FORMAT;

	std::optional<IcebergSnapshotLookup> snapshot_lookup;
};

} // namespace duckdb
