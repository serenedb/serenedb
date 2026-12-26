////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/file_system.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include <optional>
#include <string>
#include <vector>

#include <variant>

namespace duckdb {

struct IcebergPuffinBlobMetadata {
public:
	std::string type;
	std::vector<int32_t> fields;
	int64_t snapshot_id = 0;
	int64_t sequence_number = 0;
	int64_t offset = 0;
	int64_t length = 0;
	std::optional<std::string> compression_codec;
	std::optional<irs::containers::NodeHashMap<std::string, std::string>> properties;
};

struct IcebergPuffinFileMetadata {
public:
	std::vector<IcebergPuffinBlobMetadata> blobs;
	std::optional<irs::containers::NodeHashMap<std::string, std::string>> properties;
};

struct IcebergPuffinFileFooter {
public:
	IcebergPuffinFileMetadata file_metadata;
	idx_t footer_payload_size = 0;
	idx_t footer_size = 0;
};

using IcebergPuffinFileFooterResult = std::variant<IcebergPuffinFileFooter, std::string>;

class IcebergPuffinReader {
public:
	static IcebergPuffinFileFooterResult ReadFooter(FileSystem &fs, FileHandle &handle, const std::string &path,
	                                                std::optional<int64_t> expected_file_size = std::optional<int64_t>(),
	                                                std::optional<int64_t> expected_footer_size = std::optional<int64_t>());
};

} // namespace duckdb
