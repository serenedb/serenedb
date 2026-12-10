#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/qualified_name.hpp"

#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

struct IcebergTable;

struct RewriteCandidate {
	string file_path;
	int64_t file_size_in_bytes = 0;
	int64_t record_count = 0;
	vector<IcebergPartitionInfo> partition_info;
};

struct RewriteBucket {
	vector<RewriteCandidate> retained;
	//! Counted over every eligible file, so max_files_to_rewrite cannot change the gating decision below.
	int64_t eligible_count = 0;
	int64_t eligible_bytes = 0;
};

struct RewritePlan {
	QualifiedName table_name;
	int64_t starting_snapshot_id = -1;
	int64_t starting_sequence_number = 0;
	//! Iceberg spec default for write.target-file-size-bytes (same as IcebergCopyOptions::file_size_bytes).
	int64_t target_file_size_bytes = 512LL * 1024 * 1024;
	//! Keep the loaded metadata alive until commit.
	shared_ptr<IcebergTable> table_info;
	//! Files selected for rewrite after per-partition size / min_input_files gating.
	vector<RewriteCandidate> selected_candidates;
};

struct RewriteDataFilesPlanInput {
	QualifiedName table_name;
	optional<int64_t> target_file_size_bytes;
	//! Optional override; defaults to 75% of the resolved target file size.
	optional<int64_t> min_file_size_bytes;
	//! Optional override; defaults to 180% of the resolved target file size.
	optional<int64_t> max_file_size_bytes;
	int64_t min_input_files = 5;
	//! Optional upper bound on how many eligible files will be rewritten.
	optional<int64_t> max_files_to_rewrite;
	bool rewrite_all = false;
};

RewritePlan PlanRewrite(ClientContext &context, RewriteDataFilesPlanInput input);

} // namespace duckdb
