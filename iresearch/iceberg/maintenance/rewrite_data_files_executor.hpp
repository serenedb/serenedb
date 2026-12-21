#pragma once

#include "iresearch/common/types/value.hpp"
#include <vector>
#include "iresearch/main/client_context.hpp"

#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/maintenance/rewrite_data_files_planner.hpp"

namespace duckdb {

struct IcebergTable;
struct RewriteExecutionResult {
	int64_t rewritten_data_files = 0;
	int64_t added_data_files = 0;
	int64_t rewritten_bytes = 0;
	//! Added files for the REPLACE snapshot.
	std::vector<IcebergManifestEntry> new_entries;
	//! Input files to remove in the same REPLACE snapshot.
	std::vector<RewriteCandidate> rewritten_candidates;
};

//! Commit all completed rewrite output as one Iceberg REPLACE snapshot.
void CommitRewrite(ClientContext &context, const RewritePlan &plan, RewriteExecutionResult &result);

//! Best-effort cleanup for files produced before a rewrite failure.
void CleanupRewriteFiles(ClientContext &context, const IcebergTable &table_info, const std::vector<std::string> &produced_paths);

//! Validate that the currently loaded table snapshot still matches the frozen
//! rewrite plan. Empty-table plans require the table to remain snapshot-less.
void ValidateRewriteSnapshot(const RewritePlan &plan, const IcebergTable &table_info, const std::string &phase);

//! Account selected input files once into the rewrite execution result.
void AccountSelectedCandidates(const RewritePlan &plan, RewriteExecutionResult &result);

//! Pin rewrite sequence numbers on entries produced via IcebergInsert::AddFiles.
void PinRewriteSequenceNumbers(std::vector<IcebergManifestEntry> &entries, int64_t starting_sequence_number);

} // namespace duckdb
