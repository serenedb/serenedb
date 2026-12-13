#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/common/queue.hpp"
#include "iresearch/common/mutex.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {

//! A batch of scanned/cached IcebergManifestEntry items to read
struct ManifestReadBatch {
public:
	ManifestReadBatch() {
	}
	ManifestReadBatch(idx_t manifest_list_entry_idx, idx_t start_index, idx_t end_index,
	                  const IcebergManifestEntry *entries)
	    : manifest_list_entry_idx(manifest_list_entry_idx), start_index(start_index), end_index(end_index),
	      entries(entries) {
	}

public:
	idx_t manifest_list_entry_idx;
	idx_t start_index;
	idx_t end_index;
	const IcebergManifestEntry *entries = nullptr;
};

struct IcebergDataViewCursor {
	idx_t next_batch_idx = 0;
	bool has_current_batch = false;
	ManifestReadBatch current_batch;
	idx_t current_batch_offset = 0;
};

struct ManifestEntryReadState {
public:
	void PushBatch(ManifestReadBatch &&batch);
	bool GetBatch(idx_t batch_idx, ManifestReadBatch &result) const;
	bool TryReadBatch(IcebergDataViewCursor &cursor) const;

private:
	//! Lock guarding the batches against concurrent access
	mutable mutex lock;
	vector<ManifestReadBatch> batches;
};

} // namespace duckdb
