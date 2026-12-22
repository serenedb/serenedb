#pragma once

#include "iresearch/iceberg/core/deletes/iceberg_delete_data.hpp"

namespace duckdb {

struct IcebergDeletionVector {
	static std::shared_ptr<IcebergDeleteData> FromBlob(const IcebergFileIdentity &file, const_data_ptr_t blob,
	                                                   idx_t blob_length);
	static std::vector<data_t> ToBlob(IcebergDeleteData &deletes);
	//! Wrap a `deletion-vector-v1` blob (from ToBlob) in a spec-compliant Puffin file
	//! container: leading magic + blob + footer. The blob is placed at offset 4 (right
	//! after the leading magic), so the manifest entry's content_offset must be set to 4.
	static std::vector<data_t> ToPuffinFile(const std::vector<data_t> &blob, const std::string &referenced_data_file,
	                                        idx_t cardinality);
};

} // namespace duckdb
