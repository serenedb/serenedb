#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/named_parameter_map.hpp"
#include "iresearch/iceberg/planning/snapshot/iceberg_snapshot_lookup.hpp"

namespace duckdb {

static constexpr const char *VERSION_GUESSING_CONFIG_VARIABLE = "unsafe_enable_version_guessing";

// The Iceberg format version used when creating a new table without an explicit
// 'format-version' property. Valid values are 2 and 3. Version 1 is not supported
// for writing (NotImplementedException); anything outside [2, 3] is rejected
// (InvalidConfigurationException).
static constexpr const char *DEFAULT_FORMAT_VERSION_CONFIG_VARIABLE = "iceberg_default_format_version";
static constexpr uint64_t DEFAULT_ICEBERG_FORMAT_VERSION = 2;
// The highest Iceberg format version this extension can read and write
static constexpr int32_t MAX_ICEBERG_FORMAT_VERSION = 3;

static constexpr const char *METADATA_LOG_CLOCK_SKEW_CONFIG_VARIABLE = "iceberg_metadata_log_clock_skew_ms";
static constexpr int64_t DEFAULT_METADATA_LOG_CLOCK_SKEW_MS = 0;

// Compatibility escape hatch for deletion-vector files written by DuckDB Iceberg 1.5.3,
// which contain only the deletion-vector blob rather than a valid Puffin container.
static constexpr const char *SKIP_PUFFIN_VERIFICATION_CONFIG_VARIABLE = "iceberg_unsafe_skip_puffin_verification";

// When this is true, a DELETE on a v2, v3 Iceberg table whose WHERE clause is a pure
// conjunction of equality predicates writes an Iceberg equality-delete file instead
// of a positional delete (v2) or deletion vector (v3). This exists only to exercise
// the equality-delete read path.
static constexpr const char *ENABLE_EQUALITY_DELETES_CONFIG_VARIABLE = "__iceberg_unsafe_enable_equality_deletes";

static constexpr const char *UNSAFE_STRUCT_NULL_DEFAULT_INTERP_CONFIG_VARIABLE =
    "__iceberg_unsafe_struct_null_default_interp";

// Explicit '?' opts into version guessing for one call. Omitted versions require
// unsafe_enable_version_guessing before globbing. The lexicographically greatest
// metadata filename is selected, which may violate ACID constraints.
static string UNKNOWN_TABLE_VERSION = "?";

// First arg is version string, arg is either empty or ".gz" if gzip
// Allows for both "v###.gz.metadata.json" and "###.metadata.json" styles
static string DEFAULT_TABLE_VERSION_FORMAT = "v%s%s.metadata.json,%s%s.metadata.json";

// This isn't explicitly in the standard, but is a commonly used technique
static string DEFAULT_VERSION_HINT_FILE = "version-hint.text";

// By default we will use the unknown version behavior mentioned above
static string DEFAULT_TABLE_VERSION = UNKNOWN_TABLE_VERSION;

struct IcebergOptions {
public:
	IcebergOptions();
	IcebergOptions(named_argument_map_t &named_parameters);
	IcebergOptions(const IcebergOptions &) = default;
	IcebergOptions &operator=(const IcebergOptions &other);

public:
	bool allow_moved_paths = false;
	string metadata_compression_codec = "none";
	bool infer_schema = true;
	string table_version = DEFAULT_TABLE_VERSION;
	bool version_explicitly_set = false;
	string version_name_format = DEFAULT_TABLE_VERSION_FORMAT;

	optional<IcebergSnapshotLookup> snapshot_lookup;
};

} // namespace duckdb
