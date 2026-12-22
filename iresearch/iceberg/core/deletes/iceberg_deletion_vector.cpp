#include "iresearch/iceberg/core/deletes/iceberg_deletion_vector.hpp"

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/bswap.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"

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

	if (blob_length < 12) {
		throw InvalidConfigurationException("Blob is too small (length of %d bytes) to be a deletion-vector-v1",
		                                    blob_length);
	}
	const auto checksummed_data = blob + sizeof(uint32_t);
	const auto checksummed_data_length = blob_length - 2 * sizeof(uint32_t);
	if (memcmp(checksummed_data, DELETION_VECTOR_MAGIC, sizeof(DELETION_VECTOR_MAGIC)) != 0) {
		throw InvalidInputException("Magic bytes mismatch, deletion vector is corrupt!");
	}
	const auto stored_checksum = BSwap(Load<uint32_t>(checksummed_data + checksummed_data_length));
	const auto checksum = Checksum(checksummed_data, checksummed_data_length);
	if (checksum != stored_checksum) {
		throw InvalidInputException(
		    "Stored checksum (%d) does not match computed checksum (%d), the DeletionVector is corrupted",
		    stored_checksum, checksum);
	}
	auto result = std::make_shared<IcebergDeleteData>(IcebergDeleteType::DELETION_VECTOR, file);
	result->invalid_rows.reset(roaring::api::roaring64_bitmap_portable_deserialize_safe(
	    reinterpret_cast<const char *>(checksummed_data + sizeof(DELETION_VECTOR_MAGIC)),
	    checksummed_data_length - sizeof(DELETION_VECTOR_MAGIC)));
	if (!result->invalid_rows) {
		throw InvalidInputException("The bitmaps of the deletion vector are corrupt");
	}
	return result;
}

std::vector<data_t> IcebergDeletionVector::ToBlob(const irs::containers::NodeHashMap<int32_t, roaring::Roaring> &bitmaps) {
	//! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type

	// Calculate total size needed
	idx_t total_size = 0;
	total_size += sizeof(uint32_t); // vector_size field
	total_size += sizeof(uint32_t); // magic bytes
	total_size += sizeof(uint64_t); // amount of bitmaps
	for (const auto &entry : bitmaps) {
		total_size += sizeof(int32_t);                   // key
		total_size += entry.second.getSizeInBytes(true); // portable serialized bitmap
	}
	total_size += sizeof(uint32_t); // CRC checksum

	std::vector<data_t> blob_output;
	blob_output.resize(total_size);
	data_ptr_t blob_ptr = blob_output.data();

	// Write vector_size (total_size - (CRC checksum + vector_size field))
	uint32_t vector_size = BSwap(static_cast<uint32_t>(total_size - sizeof(uint32_t) - sizeof(uint32_t)));
	Store<uint32_t>(vector_size, blob_ptr);
	blob_ptr += sizeof(uint32_t);

	auto checksummed_data_start = blob_ptr;
	memcpy(blob_ptr, DELETION_VECTOR_MAGIC, 4);
	blob_ptr += sizeof(uint32_t);

	// Write each bitmap
	Store<uint64_t>(bitmaps.size(), blob_ptr);
	blob_ptr += sizeof(uint64_t);
	for (const auto &entry : bitmaps) {
		// Write key
		Store<int32_t>(entry.first, blob_ptr);
		blob_ptr += sizeof(int32_t);

		// Write bitmap
		size_t bitmap_size = entry.second.write((char *)blob_ptr, true);
		blob_ptr += bitmap_size;
	}

	auto checksummed_data_length = blob_ptr - checksummed_data_start;
	uint32_t checksum = Checksum(checksummed_data_start, checksummed_data_length);

	// Write CRC checksum (placeholder - set to 0)
	Store<uint32_t>(BSwap(checksum), blob_ptr);
	return blob_output;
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
