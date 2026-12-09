#pragma once

#include "iresearch/common/file_system.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

#include <variant>

namespace duckdb {

struct IcebergPuffinBlobMetadata {
public:
	string type;
	vector<int32_t> fields;
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	int64_t offset = 0;
	int64_t length = 0;
	optional<string> compression_codec;
	optional<case_insensitive_map_t<string>> properties;
};

struct IcebergPuffinFileMetadata {
public:
	vector<IcebergPuffinBlobMetadata> blobs;
	optional<case_insensitive_map_t<string>> properties;
};

struct IcebergPuffinFileFooter {
public:
	IcebergPuffinFileMetadata file_metadata;
	idx_t footer_payload_size = 0;
	idx_t footer_size = 0;
};

using IcebergPuffinFileFooterResult = std::variant<IcebergPuffinFileFooter, string>;

class IcebergPuffinReader {
public:
	static IcebergPuffinFileFooterResult ReadFooter(FileSystem &fs, FileHandle &handle, const string &path,
	                                                optional<int64_t> expected_file_size = optional<int64_t>(),
	                                                optional<int64_t> expected_footer_size = optional<int64_t>());
	static IcebergPuffinFileFooterResult ReadFooter(FileSystem &fs, const string &path,
	                                                optional<int64_t> expected_file_size = optional<int64_t>(),
	                                                optional<int64_t> expected_footer_size = optional<int64_t>());
};

} // namespace duckdb
