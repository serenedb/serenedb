#include "iresearch/iceberg/catalog/rest/api/iceberg_add_snapshot.hpp"

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/iceberg/catalog/rest/api/iceberg_manifest_merge.hpp"

#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "iresearch/parallel/thread_context.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/storage/external_file_cache/caching_file_system.hpp"
#include "iresearch/common/types/uuid.hpp"

#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_table_set.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

IcebergAddSnapshot::IcebergAddSnapshot(const IcebergTable &table_info, IcebergSnapshotOperationType operation)
    : IcebergTableUpdate(IcebergTableUpdateType::ADD_SNAPSHOT), operation(operation) {
	//! FIXME: Do we also need to capture the current partition spec and sort order?
	//! This is a bit of a code smell, the `IcebergTable` should instead be const
	//! and all transactional changes should live in the IcebergTransactionData
	schema_id = table_info.table_metadata.GetCurrentSchemaId();
}

bool IcebergAddSnapshot::IsRetryable() const {
	//! DELETE-retry safety is enforced in StageSingleTableCommit.
	return operation == IcebergSnapshotOperationType::APPEND || operation == IcebergSnapshotOperationType::DELETE;
}

static rest_api_objects::TableUpdate CreateAddSnapshotUpdate(const IcebergTable &table_info,
                                                             const IcebergSnapshot &snapshot) {
	rest_api_objects::TableUpdate table_update;

	table_update.add_snapshot_update = rest_api_objects::AddSnapshotUpdate();
	auto &update = *table_update.add_snapshot_update;
	update.base_update.action = "add-snapshot";
	if (table_info.table_metadata.iceberg_version >= 3 && !snapshot.first_row_id) {
		throw InvalidConfigurationException("first-row-id required for V3 tables!");
	}
	update.snapshot = snapshot.ToRESTObject();
	return table_update;
}

static std::optional<IcebergManifestListEntry> RewriteManifestFile(const IcebergManifestListEntry &list_entry,
                                                              CopyFunction &avro_copy, DatabaseInstance &db,
                                                              IcebergCommitState &commit_state, int32_t schema_id,
                                                              const VersionedIcebergManifestDeletes &deletes,
                                                              IcebergSnapshotMetrics &snapshot_metrics) {
	auto loaded_manifest = list_entry.HasManifestEntries()
	                           ? list_entry
	                           : IcebergManifestMerge::ScanManifestEntries(list_entry, commit_state, schema_id);
	D_ASSERT(loaded_manifest.manifest_metadata);
	auto &scanned_entries = loaded_manifest.GetManifestEntries();

	std::vector<IcebergManifestEntry> rewritten_entries;
	rewritten_entries.reserve(scanned_entries.size());
	bool removed_any_entries = false;
	for (auto &manifest_entry : scanned_entries) {
		auto sequence_number = manifest_entry.GetSequenceNumber(loaded_manifest.file);
		auto file_sequence_number = manifest_entry.GetFileSequenceNumber(loaded_manifest.file);
		manifest_entry.SetSequenceNumber(sequence_number);
		manifest_entry.SetFileSequenceNumber(file_sequence_number);
		//! The replacement manifest is added by this snapshot, so carried-over entries must keep their snapshot id
		manifest_entry.SetSnapshotId(manifest_entry.GetSnapshotId(loaded_manifest.file));
		if (manifest_entry.status == IcebergManifestEntryStatusType::ADDED) {
			manifest_entry.status = IcebergManifestEntryStatusType::EXISTING;
		}
		if (manifest_entry.status != IcebergManifestEntryStatusType::DELETED &&
		    deletes.IsInvalidated({manifest_entry.data_file.file_path, manifest_entry.data_file.content_offset})) {
			snapshot_metrics.RemoveManifestEntry(manifest_entry);
			manifest_entry.status = IcebergManifestEntryStatusType::DELETED;
			//! Inherits this snapshot, which deleted the file; conflict checks in other engines rely on it
			manifest_entry.SetSnapshotId(std::nullopt);
			removed_any_entries = true;
		}
		rewritten_entries.push_back(std::move(manifest_entry));
	}
	if (!removed_any_entries) {
		return std::nullopt;
	}
	return IcebergManifestMerge::WriteReplacementManifest(*loaded_manifest.manifest_metadata,
	                                                      std::move(rewritten_entries), avro_copy, db, commit_state,
	                                                      loaded_manifest.file.first_row_id);
}

static void AddManifestListEntry(IcebergManifestList &new_manifest_list, IcebergManifestListEntry &&manifest_entry) {
	if (!manifest_entry.file.added_snapshot_id) {
		new_manifest_list.AddNewManifestFile(std::move(manifest_entry));
		return;
	}
	new_manifest_list.AddExistingManifestFile(std::move(manifest_entry));
}

void IcebergAddSnapshot::ConstructManifestList(IcebergManifestList &new_manifest_list, CopyFunction &avro_copy,
                                               DatabaseInstance &db, IcebergCommitState &commit_state,
                                               IcebergSnapshotMetrics &snapshot_metrics) const {
	//! Construct the manifest list
	//! FIXME: RETRY_BLOCKER: no guarantee that no new deletes are introduced
	if (!manifest_deletes) {
		for (auto &manifest_list_entry : commit_state.manifests) {
			AddManifestListEntry(new_manifest_list, std::move(manifest_list_entry));
		}
		commit_state.manifests.clear();
		return;
	}

	for (auto &manifest_list_entry : commit_state.manifests) {
		auto rewritten_manifest = RewriteManifestFile(manifest_list_entry, avro_copy, db, commit_state, schema_id,
		                                              *manifest_deletes, snapshot_metrics);
		if (!rewritten_manifest) {
			AddManifestListEntry(new_manifest_list, std::move(manifest_list_entry));
			continue;
		}

		new_manifest_list.AddNewManifestFile(std::move(*rewritten_manifest));
	}
	commit_state.manifests.clear();
}

static int64_t ReconstructTotalFilesSize(IcebergCommitState &commit_state, int32_t schema_id) {
	int64_t total_files_size = 0;
	for (const auto &manifest : commit_state.manifests) {
		auto loaded_manifest = manifest.HasManifestEntries()
		                           ? manifest
		                           : IcebergManifestMerge::ScanManifestEntries(manifest, commit_state, schema_id);
		for (const auto &entry : loaded_manifest.GetManifestEntries()) {
			if (entry.status == IcebergManifestEntryStatusType::DELETED) {
				continue;
			}
			total_files_size =
			    IcebergUtils::AddFileSizeChecked(total_files_size, entry.data_file.GetContentSizeInBytes());
		}
	}
	return total_files_size;
}

static IcebergManifestListEntry WriteManifestListEntry(const IcebergTable &table_info,
                                                       const IcebergManifestListEntry &list_entry,
                                                       CopyFunction &avro_copy, DatabaseInstance &db,
                                                       ClientContext &context) {
	D_ASSERT(list_entry.manifest_metadata);
	IcebergManifestListEntry new_entry(list_entry.file, *list_entry.manifest_metadata);
	new_entry.manifest_entries = list_entry.manifest_entries;
	auto manifest_length = manifest_file::WriteToFile(table_info.table_metadata, new_entry, avro_copy, db, context);
	new_entry.file.manifest_length = manifest_length;
	return new_entry;
}

static std::vector<IcebergManifestListEntry>
CreateCommitManifestFiles(const std::vector<IcebergPendingManifest> &pending_manifests, const IcebergTable &table_info,
                          IcebergCommitState &commit_state, int64_t sequence_number) {
	std::vector<IcebergManifestListEntry> result;
	result.reserve(pending_manifests.size());
	auto &fs = FileSystem::GetFileSystem(commit_state.context);
	auto next_row_id = commit_state.next_row_id;
	for (const auto &pending_manifest : pending_manifests) {
		auto copied_entries = pending_manifest.GetEntries();
		auto copied_manifest = IcebergManifestListEntry::CreateFromEntries(
		    fs, sequence_number, table_info.table_metadata, pending_manifest.GetMetadata(), std::move(copied_entries),
		    next_row_id);
		result.push_back(std::move(copied_manifest));
	}
	return result;
}

void IcebergAddSnapshot::CreateUpdate(DatabaseInstance &db, ClientContext &context,
                                      IcebergCommitState &commit_state) const {
	auto avro_copy_p = Catalog::GetBuiltinEntry<CopyFunctionCatalogEntry>(db, "avro");
	D_ASSERT(avro_copy_p);
	auto &avro_copy = avro_copy_p->function;

	auto &table_metadata = commit_state.table_info.table_metadata;
	const auto snapshot_id = IcebergSnapshot::NewSnapshotId();
	const auto sequence_number = commit_state.next_sequence_number++;
	auto uncommitted_manifest_files =
	    CreateCommitManifestFiles(pending_manifests, commit_state.table_info, commit_state, sequence_number);
	D_ASSERT(!uncommitted_manifest_files.empty());

	auto &fs = FileSystem::GetFileSystem(context);
	auto manifest_list_uuid = UUID::ToString(UUID::GenerateRandomUUID());
	auto manifest_list_path = fs.JoinPath(table_metadata.GetMetadataPath(fs),
	                                      absl::StrCat("snap-", snapshot_id, "-", manifest_list_uuid, ".avro"));

	//! Construct the snapshot
	IcebergSnapshot new_snapshot(schema_id);
	new_snapshot.operation = operation;
	new_snapshot.snapshot_id = snapshot_id;
	new_snapshot.sequence_number = sequence_number;
	new_snapshot.manifest_list = manifest_list_path;
	new_snapshot.timestamp_ms = Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp());

	optional_ptr<const IcebergSnapshot> parent_snapshot = commit_state.latest_snapshot;
	if (parent_snapshot) {
		new_snapshot.metrics = IcebergSnapshotMetrics(*parent_snapshot);
		new_snapshot.parent_snapshot_id = parent_snapshot->snapshot_id;
		if (!new_snapshot.metrics.HasTotalFilesSize()) {
			new_snapshot.metrics.SetTotalFilesSize(ReconstructTotalFilesSize(commit_state, schema_id));
		}
	}

	//! Create a new manifest list, populate it with the content of the old manifest list (altered if necessary)
	IcebergManifestList new_manifest_list(snapshot_id, sequence_number, manifest_list_path);
	ConstructManifestList(new_manifest_list, avro_copy, db, commit_state, new_snapshot.metrics);

	if (table_metadata.iceberg_version >= 3) {
		new_snapshot.first_row_id = commit_state.next_row_id;
		new_snapshot.added_rows = 0;
	}

	irs::containers::ReserveMore(commit_state.created_metadata_files, uncommitted_manifest_files.size());
	for (auto &manifest_list_entry : uncommitted_manifest_files) {
		auto &manifest_file = manifest_list_entry.file;
		new_snapshot.metrics.AddManifestListEntry(manifest_list_entry);

		auto new_manifest_list_entry =
		    WriteManifestListEntry(commit_state.table_info, manifest_list_entry, avro_copy, db, context);
		commit_state.created_metadata_files.push_back(new_manifest_list_entry.file.manifest_path);
		new_manifest_list.AddNewManifestFile(std::move(new_manifest_list_entry));

		if (table_metadata.iceberg_version >= 3) {
			D_ASSERT(manifest_file.counts && manifest_file.counts->added_rows_count &&
			         manifest_file.counts->existing_rows_count);
			commit_state.next_row_id +=
			    *manifest_file.counts->existing_rows_count + *manifest_file.counts->added_rows_count;

			if (manifest_file.content == IcebergManifestContentType::DATA) {
				*new_snapshot.added_rows += *manifest_file.counts->added_rows_count;
			}
		}
	}

	manifest_list::WriteToFile(table_metadata, new_manifest_list, avro_copy, db, context);
	commit_state.created_metadata_files.push_back(manifest_list_path);
	commit_state.manifests = new_manifest_list.GetManifestListEntries();

	commit_state.created_snapshots.push_back(new_snapshot);
	commit_state.latest_snapshot = commit_state.created_snapshots.back();

	//! Finally add a Iceberg REST Catalog 'TableUpdate' to commit
	commit_state.table_change.updates.push_back(
	    CreateAddSnapshotUpdate(commit_state.table_info, *commit_state.latest_snapshot));
}

void IcebergAddSnapshot::AddPendingManifest(IcebergPendingManifest manifest) {
	pending_manifests.push_back(std::move(manifest));
}

void IcebergAddSnapshot::SetManifestDeletes(VersionedIcebergManifestDeletes manifest_deletes_p) {
	manifest_deletes.emplace(std::move(manifest_deletes_p));
}

const std::vector<IcebergPendingManifest> &IcebergAddSnapshot::GetPendingManifests() const {
	return pending_manifests;
}

} // namespace duckdb
