#include "iresearch/iceberg/maintenance/rewrite_data_files_planner.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/value.hpp"

#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_table_metadata.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"
#include "iresearch/iceberg/maintenance/maintenance_table_loader.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/btree_map.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

namespace {

//! Iceberg spec default for write.target-file-size-bytes (same as IcebergCopyOptions::file_size_bytes).
constexpr int64_t DEFAULT_TARGET_FILE_SIZE_BYTES = 512LL * 1024 * 1024;
constexpr int64_t MIN_TARGET_FILE_SIZE_BYTES = 100;

int64_t ParseTargetFileSizeProperty(const std::string &value, const std::string &property) {
	idx_t parsed_value;
	if (!TryCast::Operation<string_t, idx_t>(string_t(value), parsed_value)) {
		auto error = StringUtil::TryParseFormattedBytes(value, parsed_value);
		if (!error.empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("iceberg_rewrite_data_files: invalid '", property, "': ", error));
		}
	}
	if (parsed_value < static_cast<idx_t>(MIN_TARGET_FILE_SIZE_BYTES)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("iceberg_rewrite_data_files: '", property, "' must be >= ", MIN_TARGET_FILE_SIZE_BYTES,
		                        " bytes, got ", parsed_value));
	}
	if (parsed_value > static_cast<idx_t>(NumericLimits<int64_t>::Maximum())) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("iceberg_rewrite_data_files: '", property, "' is too large"));
	}
	return static_cast<int64_t>(parsed_value);
}

int64_t ResolveTargetFileSizeBytes(const RewriteDataFilesPlanInput &input, const IcebergTableMetadata &metadata) {
	if (input.target_file_size_bytes) {
		return input.target_file_size_bytes.value();
	}
	auto &properties = metadata.GetTableProperties();
	auto it = properties.find("write.parquet.target-file-size-bytes");
	if (it != properties.end()) {
		return ParseTargetFileSizeProperty(it->second, "write.parquet.target-file-size-bytes");
	}
	it = properties.find("write.target-file-size-bytes");
	if (it != properties.end()) {
		return ParseTargetFileSizeProperty(it->second, "write.target-file-size-bytes");
	}
	return DEFAULT_TARGET_FILE_SIZE_BYTES;
}

//! Spark SizeBasedFileRewriter defaults: min = 75% of target, max = 180% of target.
int64_t ResolveMinFileSizeBytes(const RewriteDataFilesPlanInput &input, int64_t target_file_size_bytes) {
	if (input.min_file_size_bytes) {
		return input.min_file_size_bytes.value();
	}
	return (target_file_size_bytes * 3) / 4;
}

int64_t ResolveMaxFileSizeBytes(const RewriteDataFilesPlanInput &input, int64_t target_file_size_bytes) {
	if (input.max_file_size_bytes) {
		return input.max_file_size_bytes.value();
	}
	return (target_file_size_bytes * 9) / 5;
}

bool BucketQualifies(const RewriteBucket &bucket, const RewriteDataFilesPlanInput &input,
                     int64_t target_file_size_bytes) {
	if (input.rewrite_all) {
		return true;
	}
	//! Spark SizeBasedFileRewriter: rewrite when the group has enough files,
	//! or at least two files whose total size already meets the target.
	if (bucket.eligible_count >= input.min_input_files) {
		return true;
	}
	return bucket.eligible_count >= 2 && bucket.eligible_bytes >= target_file_size_bytes;
}

void ConsiderCandidate(RewriteBucket &bucket, RewriteCandidate cand, const RewriteDataFilesPlanInput &input) {
	//! Match Spark: rewrite undersized or oversized files; leave the band alone.
	if (!input.rewrite_all && cand.file_size_in_bytes >= input.min_file_size_bytes.value() &&
	    cand.file_size_in_bytes <= input.max_file_size_bytes.value()) {
		return;
	}
	bucket.eligible_count++;
	bucket.eligible_bytes += cand.file_size_in_bytes;
	if (input.max_files_to_rewrite &&
	    bucket.retained.size() >= static_cast<idx_t>(input.max_files_to_rewrite.value())) {
		//! Partition already has a Spark-style subList prefix; keep counting so gating stays cap-independent.
		return;
	}
	bucket.retained.push_back(std::move(cand));
}

bool UnpartitionedCollectionComplete(const RewriteBucket &bucket, const RewriteDataFilesPlanInput &input,
                                     int64_t target_file_size_bytes) {
	if (!input.max_files_to_rewrite) {
		return false;
	}
	if (bucket.retained.size() < static_cast<idx_t>(input.max_files_to_rewrite.value())) {
		return false;
	}
	return BucketQualifies(bucket, input, target_file_size_bytes);
}

void SelectFromBucket(RewritePlan &plan, RewriteBucket &bucket, const RewriteDataFilesPlanInput &input,
                      idx_t &remaining, bool capped) {
	if (!BucketQualifies(bucket, input, plan.target_file_size_bytes)) {
		return;
	}
	for (auto &cand : bucket.retained) {
		if (capped && remaining == 0) {
			return;
		}
		plan.selected_candidates.push_back(std::move(cand));
		if (capped) {
			remaining--;
		}
	}
}

idx_t RemainingRewriteCap(const RewriteDataFilesPlanInput &input, bool &capped) {
	capped = input.max_files_to_rewrite.has_value();
	if (capped) {
		return NumericCast<idx_t>(input.max_files_to_rewrite.value());
	}
	return NumericLimits<idx_t>::Maximum();
}

void SelectCandidates(RewritePlan &plan, const RewriteDataFilesPlanInput &input, RewriteBucket &bucket) {
	bool capped;
	idx_t remaining = RemainingRewriteCap(input, capped);
	SelectFromBucket(plan, bucket, input, remaining, capped);
}

void SelectCandidates(RewritePlan &plan, const RewriteDataFilesPlanInput &input,
                      absl::btree_map<std::string, RewriteBucket> &per_partition) {
	bool capped;
	idx_t remaining = RemainingRewriteCap(input, capped);
	for (auto &kv : per_partition) {
		if (capped && remaining == 0) {
			return;
		}
		SelectFromBucket(plan, kv.second, input, remaining, capped);
	}
}

void AssertCurrentPartitionSpec(const IcebergManifestListEntry &list_entry, int32_t default_spec_id) {
	//! Guard against partition spec evolution: reject until multi-spec support is implemented.
	if (list_entry.file.partition_spec_id != default_spec_id) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("iceberg_rewrite_data_files: table has data files written under partition spec ",
		                        list_entry.file.partition_spec_id, " but current default spec is ", default_spec_id,
		                        "; partition spec evolution is not yet supported"));
	}
}

std::optional<RewriteCandidate> TryMakeRewriteCandidate(const IcebergManifestEntry &entry) {
	if (entry.status == IcebergManifestEntryStatusType::DELETED) {
		return std::nullopt;
	}
	if (entry.data_file.content != IcebergManifestEntryContentType::DATA) {
		return std::nullopt;
	}
	RewriteCandidate cand;
	cand.file_path = entry.data_file.file_path;
	cand.file_size_in_bytes = entry.data_file.file_size_in_bytes;
	cand.record_count = entry.data_file.record_count;
	cand.partition_info = entry.data_file.partition_info;
	return cand;
}

void CollectUnpartitionedCandidates(RewriteBucket &bucket, const std::vector<IcebergManifestListEntry> &manifest_files,
                                    const RewriteDataFilesPlanInput &input, int32_t default_spec_id,
                                    int64_t target_file_size_bytes) {
	for (const auto &list_entry : manifest_files) {
		if (list_entry.file.content != IcebergManifestContentType::DATA) {
			continue;
		}
		AssertCurrentPartitionSpec(list_entry, default_spec_id);
		if (UnpartitionedCollectionComplete(bucket, input, target_file_size_bytes)) {
			//! Cap and group gating are already satisfied; remaining DATA manifests
			//! are still checked above for partition spec evolution.
			continue;
		}
		for (const auto &entry : list_entry.GetManifestEntries()) {
			auto cand = TryMakeRewriteCandidate(entry);
			if (!cand) {
				continue;
			}
			ConsiderCandidate(bucket, std::move(*cand), input);
			if (UnpartitionedCollectionComplete(bucket, input, target_file_size_bytes)) {
				break;
			}
		}
	}
}

//! Canonical partition key used by the bin-packer.
std::string PartitionBucketKey(const std::vector<IcebergPartitionInfo> &partition_info) {
	if (partition_info.empty()) {
		return "";
	}
	std::vector<const IcebergPartitionInfo *> sorted;
	sorted.reserve(partition_info.size());
	for (auto &p : partition_info) {
		sorted.push_back(&p);
	}
	absl::c_sort(sorted, [](const IcebergPartitionInfo *a, const IcebergPartitionInfo *b) {
		return a->field_id < b->field_id;
	});
	//! Length-prefix values so partition keys cannot collide on delimiters.
	return absl::StrJoin(sorted, "", [](std::string *out, const IcebergPartitionInfo *p) {
		if (p->value.IsNull()) {
			absl::StrAppend(out, p->field_id, ":NULL;");
			return;
		}
		const auto val_str = p->value.ToString();
		absl::StrAppend(out, p->field_id, ":", val_str.size(), ":", val_str, ";");
	});
}

void CollectPartitionedCandidates(absl::btree_map<std::string, RewriteBucket> &per_partition,
                                  const std::vector<IcebergManifestListEntry> &manifest_files,
                                  const RewriteDataFilesPlanInput &input, int32_t default_spec_id) {
	for (const auto &list_entry : manifest_files) {
		if (list_entry.file.content != IcebergManifestContentType::DATA) {
			continue;
		}
		AssertCurrentPartitionSpec(list_entry, default_spec_id);
		for (const auto &entry : list_entry.GetManifestEntries()) {
			auto cand = TryMakeRewriteCandidate(entry);
			if (!cand) {
				continue;
			}
			auto &bucket = per_partition[PartitionBucketKey(cand->partition_info)];
			ConsiderCandidate(bucket, std::move(*cand), input);
		}
	}
}

} // namespace

RewritePlan PlanRewrite(ClientContext &context, RewriteDataFilesPlanInput input) {
	RewritePlan plan;
	plan.table_name = input.table_name;

	auto table_info_ptr = ReloadIcebergTableShared(context, input.table_name, "iceberg_rewrite_data_files");
	auto &table_info = *table_info_ptr;
	auto &table_metadata = table_info.table_metadata;
	if (table_metadata.iceberg_version < 2) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("iceberg_rewrite_data_files on Iceberg V", table_metadata.iceberg_version, " tables"));
	}
	plan.target_file_size_bytes = ResolveTargetFileSizeBytes(input, table_metadata);
	input.min_file_size_bytes = ResolveMinFileSizeBytes(input, plan.target_file_size_bytes);
	input.max_file_size_bytes = ResolveMaxFileSizeBytes(input, plan.target_file_size_bytes);
	if (input.min_file_size_bytes.value() > input.max_file_size_bytes.value()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
		                ERR_MSG("iceberg_rewrite_data_files: resolved 'min_file_size_bytes' (",
		                        input.min_file_size_bytes.value(), ") must be <= 'max_file_size_bytes' (",
		                        input.max_file_size_bytes.value(), ")"));
	}
	plan.table_info = std::move(table_info_ptr);

	if (table_metadata.iceberg_version >= 3) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("iceberg_rewrite_data_files does not yet support V3 tables"));
	}

	auto latest_snapshot = table_metadata.GetLatestSnapshot();
	if (!latest_snapshot) {
		//! Brand-new table — no snapshot to rewrite against. Caller treats this
		//! as a no-op success; executor and commit step must not run on this plan.
		return plan;
	}

	if (!latest_snapshot->snapshot_id) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG("snapshot.snapshot_id is not set"));
	}
	if (!latest_snapshot->sequence_number) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED), ERR_MSG("snapshot.sequence_number is not set"));
	}
	plan.starting_snapshot_id = *latest_snapshot->snapshot_id;
	//! Rewritten files use the sequence number of the snapshot being compacted.
	plan.starting_sequence_number = *latest_snapshot->sequence_number;

	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = latest_snapshot;
	snapshot_info.schema_id = table_metadata.GetCurrentSchemaId();

	//! Install vended storage secrets before reading manifest lists from object storage.
	table_info.LoadCredentials(context);

	IcebergOptions options;
	auto manifest_list =
	    IcebergManifestList::Load(table_metadata.GetLocation(), table_metadata, snapshot_info, context, options);

	const auto &manifest_files = manifest_list->GetManifestFilesConst();
	if (manifest_files.empty()) {
		return plan;
	}

	auto default_spec_id = table_metadata.default_spec_id;
	const bool unpartitioned = !table_metadata.HasPartitionSpec();
	if (unpartitioned) {
		RewriteBucket bucket;
		CollectUnpartitionedCandidates(bucket, manifest_files, input, default_spec_id, plan.target_file_size_bytes);
		SelectCandidates(plan, input, bucket);
	} else {
		absl::btree_map<std::string, RewriteBucket> per_partition;
		CollectPartitionedCandidates(per_partition, manifest_files, input, default_spec_id);
		SelectCandidates(plan, input, per_partition);
	}

	return plan;
}

} // namespace duckdb
