//===----------------------------------------------------------------------===//
//                         DuckDB - arrow
//
// writer/arrow_stream_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once
#include "iresearch/common/mutex.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/arrow/writer/column_data_collection_serializer.hpp"

namespace duckdb {
namespace ext_arrow {

struct ArrowFieldMetadata {
	idx_t column_index;
	vector<pair<string, string>> metadata;
};

struct ArrowStreamWriter {
	ArrowStreamWriter(const ClientProperties &options, FileSystem &fs, const string &file_path,
	                  const vector<LogicalType> &logical_types, const ArrowSchema &schema,
	                  const vector<pair<string, string>> &metadata, const vector<ArrowFieldMetadata> &field_metadata,
	                  const ArrowIpcCompressionOptions &compression, bool file_format, bool size_metadata);

	void InitSchema(const ArrowSchema &schema, const vector<pair<string, string>> &metadata,
	                const vector<ArrowFieldMetadata> &field_metadata);

	void InitOutputFile(FileSystem &fs, const string &file_path);

	void WriteSchema();

	unique_ptr<ColumnDataCollectionSerializer> NewSerializer() const;

	void Flush(ColumnDataCollectionSerializer &serializer);

	void Finalize();

	CopyFileWriter &File() {
		return *file;
	}

	static bool IsSizeMetadataKey(const string &key);

	//! Describes the type of every field, nested children included, under the
	//! <type_metadata_namespace>:type keys
	static void SetTypeMetadata(ArrowSchema &schema, const vector<LogicalType> &types,
	                            const string &type_metadata_namespace);
	static bool IsTypeMetadataKey(const string &key, const string &type_metadata_namespace);

private:
	void WriteFooter();

	ClientProperties options;
	irs::TrackedAllocator<> allocator;
	ArrowIpcCompressionOptions compression;
	vector<LogicalType> logical_types;
	bool file_format;
	bool size_metadata;
	mutex lock;
	unique_ptr<CopyFileWriter> file;
	vector<ArrowIpcBlock> blocks;
	idx_t schema_message_size = 0;
	//! The record batch totals SIZE_METADATA writes and RETURN_STATS reports
	ArrowBatchStats batch_stats {};
	Value footer_size_bytes;
	ArrowSchemaWrapper schema;
};

} // namespace ext_arrow
} // namespace duckdb
