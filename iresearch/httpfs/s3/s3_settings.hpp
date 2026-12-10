#pragma once

#include "iresearch/httpfs/s3/s3_provider.hpp"

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_ptr.hpp"

namespace duckdb {

struct DBConfig;
class FileOpener;

struct S3UploadConfig {
public:
	static S3UploadConfig Create(uint64_t max_file_size, uint64_t max_parts, const S3MultipartUploadPolicy &policy);
	static S3UploadConfig ReadFrom(optional_ptr<FileOpener> opener, const S3Provider &provider);
	static bool ChecksumEnabled(optional_ptr<FileOpener> opener, const S3Provider &provider);

	idx_t TargetPartSize(idx_t reserved_parts) const;
	idx_t DirectPartSize(idx_t reserved_parts, idx_t remaining) const;
	bool HasPartCapacity(idx_t reserved_parts) const;

public:
	//! Default upload limits
	static constexpr uint64_t DEFAULT_MAX_FILESIZE = 80000000000;
	static constexpr uint64_t DEFAULT_MAX_PARTS_PER_FILE = 10000;
	static constexpr idx_t DEFAULT_PARTS_IN_FLIGHT = 20;
	static constexpr idx_t PART_SIZE_TIERS = 11;

	uint64_t max_file_size = 0;
	idx_t max_parts = 0;
	//! Parts of one upload sent at the same time; with 1 every part is sent by the write that fills it
	idx_t parts_in_flight = DEFAULT_PARTS_IN_FLIGHT;
	idx_t initial_part_size = 0;
	idx_t growth_interval = 0;
	idx_t maximum_part_size = 0;
	S3MultipartPartSizeStrategy part_size_strategy = S3MultipartPartSizeStrategy::ADAPTIVE;
	bool checksum = true;
	bool exclusive = false;
};

struct S3Settings {
	static constexpr idx_t DEFAULT_LIST_CONCURRENCY = 256;

	static void Register(DBConfig &config);
	static void Initialize(DBConfig &config);
};

} // namespace duckdb
