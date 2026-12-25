#include "iresearch/iceberg/core/deletes/iceberg_deletion_vector.hpp"

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/str_cat.h>
#include <zlib.h>

namespace duckdb {

static constexpr uint8_t DELETION_VECTOR_MAGIC[4] = {0xD1, 0xD3, 0x39, 0x64};

static uint32_t Checksum(const_data_ptr_t data, idx_t length) {
	return static_cast<uint32_t>(crc32_z(0, data, length));
}

std::shared_ptr<IcebergDeleteData> IcebergDeletionVector::FromBlob(const IcebergFileIdentity &file,
                                                                   const_data_ptr_t blob, idx_t blob_length) {
	//! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type

	using namespace roaring::api;
	constexpr idx_t MINIMUM_LENGTH = sizeof(uint32_t) + sizeof(DELETION_VECTOR_MAGIC) + sizeof(uint32_t);
	const auto checksummed_data = blob + sizeof(uint32_t);
	const auto checksummed_data_length = blob_length - 2 * sizeof(uint32_t);
	const auto bitmaps = reinterpret_cast<const char *>(checksummed_data + sizeof(DELETION_VECTOR_MAGIC));
	const auto bitmaps_length = blob_length - MINIMUM_LENGTH;

	auto result = std::make_shared<IcebergDeleteData>(IcebergDeleteType::DELETION_VECTOR, file);
	auto &rows = result->invalid_rows;
	std::string_view error;
	if (blob_length < MINIMUM_LENGTH || absl::big_endian::Load32(blob) != checksummed_data_length) {
		error = "its length field does not match its length";
	} else if (absl::big_endian::Load32(checksummed_data + checksummed_data_length) !=
	           Checksum(checksummed_data, checksummed_data_length)) {
		error = "its checksum does not match its content";
	} else if (memcmp(checksummed_data, DELETION_VECTOR_MAGIC, sizeof(DELETION_VECTOR_MAGIC)) != 0) {
		error = "its magic bytes are wrong";
	} else if (roaring64_bitmap_portable_deserialize_size(bitmaps, bitmaps_length) != bitmaps_length) {
		error = "its bitmaps do not match its length";
	} else {
		rows.reset(roaring64_bitmap_portable_deserialize_safe(bitmaps, bitmaps_length));
		if (!rows || !roaring64_bitmap_internal_validate(rows.get(), nullptr) ||
		    roaring64_bitmap_maximum(rows.get()) > std::numeric_limits<int64_t>::max()) {
			error = "its rows are out of order or out of range";
		}
	}
	if (!error.empty()) [[unlikely]] {
		throw InvalidConfigurationException("Deletion vector at offset %d of file '%s' is corrupt: %s",
		                                    *file.content_offset, file.file_path, error);
	}
	return result;
}

std::vector<data_t> IcebergDeletionVector::ToBlob(IcebergDeleteData &deletes) {
	//! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type

	deletes.RunLengthEncode();
	const auto rows = deletes.invalid_rows.get();
	const auto checksummed_data_length =
	    sizeof(DELETION_VECTOR_MAGIC) + roaring::api::roaring64_bitmap_portable_size_in_bytes(rows);

	std::vector<data_t> blob(sizeof(uint32_t) + checksummed_data_length + sizeof(uint32_t));
	const auto checksummed_data = blob.data() + sizeof(uint32_t);
	absl::big_endian::Store32(blob.data(), static_cast<uint32_t>(checksummed_data_length));
	memcpy(checksummed_data, DELETION_VECTOR_MAGIC, sizeof(DELETION_VECTOR_MAGIC));
	roaring::api::roaring64_bitmap_portable_serialize(
	    rows, reinterpret_cast<char *>(checksummed_data + sizeof(DELETION_VECTOR_MAGIC)));
	absl::big_endian::Store32(checksummed_data + checksummed_data_length,
	                          Checksum(checksummed_data, checksummed_data_length));
	return blob;
}

std::vector<data_t> IcebergDeletionVector::ToPuffinFile(const std::vector<data_t> &blob, const std::string &referenced_data_file,
                                                        idx_t cardinality) {
	//! Wrap a `deletion-vector-v1` blob in a valid Puffin file container.
	//! https://iceberg.apache.org/puffin-spec/
	//! File layout:   Magic | Blob | Footer
	//! Footer layout: Magic | FooterPayload (JSON) | FooterPayloadSize (4 bytes, little-endian) |
	//!                Flags (4 bytes) | Magic
	constexpr data_t PUFFIN_MAGIC[4] = {0x50, 0x46, 0x41, 0x31}; //! "PFA1"
	const idx_t blob_offset = sizeof(PUFFIN_MAGIC);

	//! Build the FooterPayload (FileMetadata). Per the spec, for `deletion-vector-v1` the blob's
	//! `snapshot-id` and `sequence-number` must be -1, and it must carry the `referenced-data-file`
	//! and `cardinality` properties. The blob is not compressed (no `compression-codec`).
	JSONWriter writer;
	auto root = writer.CreateObject();
	writer.SetRoot(root);
	auto blobs = writer.CreateArray();
	root.Add("blobs", blobs);
	auto blob_meta = writer.CreateObject();
	blobs.Append(blob_meta);
	blob_meta.AddString("type", "deletion-vector-v1");
	blob_meta.Add("fields", writer.CreateArray());
	blob_meta.Add("snapshot-id", writer.CreateSignedInteger(-1));
	blob_meta.Add("sequence-number", writer.CreateSignedInteger(-1));
	blob_meta.Add("offset", writer.CreateSignedInteger(static_cast<int64_t>(blob_offset)));
	blob_meta.Add("length", writer.CreateSignedInteger(static_cast<int64_t>(blob.size())));
	auto props = writer.CreateObject();
	blob_meta.Add("properties", props);
	props.AddString("referenced-data-file", referenced_data_file);
	props.AddString("cardinality", absl::StrCat(cardinality));
	auto footer_payload = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);

	const idx_t footer_payload_size = footer_payload.size();
	const idx_t total_size = blob_offset + blob.size() + sizeof(PUFFIN_MAGIC) + footer_payload_size +
	                         sizeof(int32_t) /* FooterPayloadSize */ + sizeof(uint32_t) /* Flags */ +
	                         sizeof(PUFFIN_MAGIC);

	std::vector<data_t> file_output;
	file_output.resize(total_size);
	data_ptr_t ptr = file_output.data();

	//! Magic
	memcpy(ptr, PUFFIN_MAGIC, sizeof(PUFFIN_MAGIC));
	ptr += sizeof(PUFFIN_MAGIC);
	//! Blob (starts at blob_offset == 4)
	memcpy(ptr, blob.data(), blob.size());
	ptr += blob.size();
	//! Footer: leading Magic
	memcpy(ptr, PUFFIN_MAGIC, sizeof(PUFFIN_MAGIC));
	ptr += sizeof(PUFFIN_MAGIC);
	//! Footer: FooterPayload (uncompressed UTF-8 JSON)
	memcpy(ptr, footer_payload.c_str(), footer_payload_size);
	ptr += footer_payload_size;
	//! Footer: FooterPayloadSize (4-byte signed int, little-endian)
	Store<int32_t>(static_cast<int32_t>(footer_payload_size), ptr);
	ptr += sizeof(int32_t);
	//! Footer: Flags (4 bytes; bit 0 of byte 0 = FooterPayload compressed -> 0 == uncompressed)
	Store<uint32_t>(0, ptr);
	ptr += sizeof(uint32_t);
	//! Footer: trailing Magic
	memcpy(ptr, PUFFIN_MAGIC, sizeof(PUFFIN_MAGIC));

	return file_output;
}

} // namespace duckdb
