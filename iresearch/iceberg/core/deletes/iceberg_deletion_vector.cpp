#include "iresearch/iceberg/core/deletes/iceberg_deletion_vector.hpp"

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/bswap.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/utils/containers/reserve.hpp"

#include <absl/strings/str_cat.h>
#include <zlib.h>

namespace duckdb {

static uint32_t Checksum(const_data_ptr_t data, idx_t length) {
	return static_cast<uint32_t>(crc32_z(0, data, length));
}

std::shared_ptr<IcebergDeletionVectorData>
IcebergDeletionVectorData::FromBlob(const IcebergFileIdentity &file, const_data_ptr_t blob_start, idx_t blob_length) {
	//! https://iceberg.apache.org/puffin-spec/#deletion-vector-v1-blob-type

	auto blob_end = blob_start + blob_length;
	auto vector_size = Load<uint32_t>(blob_start);
	vector_size = BSwap(vector_size);
	blob_start += sizeof(uint32_t);
	D_ASSERT(blob_start < blob_end);

	if (blob_length < 12) {
		throw InvalidConfigurationException("Blob is too small (length of %d bytes) to be a deletion-vector-v1",
		                                    blob_length);
	}
	constexpr char DELETION_VECTOR_MAGIC[] = {'\xD1', '\xD3', '\x39', '\x64'};
	char magic_bytes[4];

	auto checksummed_data_start = blob_start;
	memcpy(magic_bytes, blob_start, 4);
	blob_start += 4;
	vector_size -= 4;
	D_ASSERT(blob_start < blob_end);

	auto memcmp_res = memcmp(DELETION_VECTOR_MAGIC, magic_bytes, 4);
	if (memcmp_res != 0) {
		throw InvalidInputException("Magic bytes mismatch, deletion vector is corrupt!");
	}

	int64_t amount_of_bitmaps = Load<int64_t>(blob_start);
	blob_start += sizeof(int64_t);
	vector_size -= sizeof(int64_t);
	D_ASSERT(blob_start < blob_end);

	auto result_p = std::make_shared<IcebergDeletionVectorData>(file);
	auto &result = *result_p;
	result.bitmaps.reserve(amount_of_bitmaps);
	for (int64_t i = 0; i < amount_of_bitmaps; i++) {
		auto key = Load<int32_t>(blob_start);
		blob_start += sizeof(int32_t);
		vector_size -= sizeof(int32_t);
		D_ASSERT(blob_start < blob_end);

		size_t bitmap_size =
		    roaring::api::roaring_bitmap_portable_deserialize_size((const char *)blob_start, vector_size);
		auto bitmap = roaring::Roaring::readSafe((const char *)blob_start, bitmap_size);
		blob_start += bitmap_size;
		vector_size -= bitmap_size;
		D_ASSERT(blob_start < blob_end);
		result.bitmaps.emplace(key, std::move(bitmap));
	}
	//! Compute and compare the checksum
	auto checksummed_data_length = blob_start - checksummed_data_start;
	auto stored_checksum = BSwap(Load<uint32_t>(blob_start));
	blob_start += sizeof(uint32_t);
	D_ASSERT(blob_start == blob_end);

	uint32_t checksum = Checksum(checksummed_data_start, checksummed_data_length);
	if (checksum != stored_checksum) {
		throw InvalidInputException(
		    "Stored checksum (%d) does not match computed checksum (%d), the DeletionVector is corrupted",
		    stored_checksum, checksum);
	}
	return result_p;
}

idx_t IcebergDeletionVector::Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) {
	if (count == 0) {
		return 0;
	}
	result_sel.Initialize(STANDARD_VECTOR_SIZE);
	idx_t selection_idx = 0;

	auto &bitmaps = data->bitmaps;
	idx_t offset = 0;
	while (offset < count) {
		const row_t current_row = start_row_index + offset;
		const int32_t high = static_cast<int32_t>(current_row >> 32);

		const row_t next_high_boundary = ((static_cast<row_t>(high) + 1) << 32);
		//! FIXME: How do we test this? These offsets are **huge**
		const idx_t next_offset = std::min<idx_t>(start_row_index + count, next_high_boundary) - start_row_index;

		absl::MutexLock guard(lock);
		//! Update the state
		if (!current_high || *current_high != high) {
			auto it = bitmaps.find(high);
			if (it == bitmaps.end()) {
				current_bitmap = nullptr;
			} else {
				current_bitmap = it->second;
				bulk_context = roaring::BulkContext();
			}
			current_high = high;
		}

		if (!current_bitmap) {
			for (idx_t i = offset; i < next_offset; ++i) {
				result_sel.set_index(selection_idx++, i);
			}
		} else {
			const roaring::Roaring &bitmap = *current_bitmap;
			for (idx_t i = offset; i < next_offset; ++i) {
				uint32_t low_bits = static_cast<uint32_t>((start_row_index + i) & 0xFFFFFFFF);
				const bool is_deleted = bitmap.containsBulk(bulk_context, low_bits);
				result_sel.set_index(selection_idx, i);
				selection_idx += !is_deleted;
			}
		}

		offset = next_offset;
	}
	return selection_idx;
}

std::unique_ptr<DeleteFilter> IcebergDeletionVectorData::ToFilter() const {
	return std::make_unique<IcebergDeletionVector>(shared_from_this());
}

void IcebergDeletionVectorData::AddTo(roaring::api::roaring64_bitmap_t &rows) const {
	std::vector<uint64_t> positions;
	for (const auto &[high, bitmap] : bitmaps) {
		positions.clear();
		irs::containers::ReserveMore(positions, bitmap.cardinality());
		for (const auto low : bitmap) {
			positions.push_back(static_cast<uint64_t>(high) << 32 | low);
		}
		roaring::api::roaring64_bitmap_add_many(&rows, positions.size(), positions.data());
	}
}

IcebergPuffinFile IcebergDeletionVectorData::ToPuffinFile(const roaring::api::roaring64_bitmap_t &rows,
                                                          const std::string &referenced_data_file) {
	constexpr std::string_view PUFFIN_MAGIC = "PFA1";
	constexpr std::string_view VECTOR_MAGIC = "\xD1\xD3\x39\x64";
	const auto vector_size = VECTOR_MAGIC.size() + roaring::api::roaring64_bitmap_portable_size_in_bytes(&rows);
	IcebergPuffinFile file {
	    .blob_offset = PUFFIN_MAGIC.size(),
	    .blob_size = static_cast<int64_t>(sizeof(uint32_t) + vector_size + sizeof(uint32_t)),
	};

	JSONWriter writer;
	auto root = writer.CreateObject();
	writer.SetRoot(root);
	auto blobs = writer.CreateArray();
	root.Add("blobs", blobs);
	auto blob = writer.CreateObject();
	blobs.Append(blob);
	blob.AddString("type", "deletion-vector-v1");
	blob.Add("fields", writer.CreateArray());
	blob.Add("snapshot-id", writer.CreateSignedInteger(-1));
	blob.Add("sequence-number", writer.CreateSignedInteger(-1));
	blob.Add("offset", writer.CreateSignedInteger(file.blob_offset));
	blob.Add("length", writer.CreateSignedInteger(file.blob_size));
	auto properties = writer.CreateObject();
	blob.Add("properties", properties);
	properties.AddString("referenced-data-file", referenced_data_file);
	properties.AddString("cardinality", absl::StrCat(roaring::api::roaring64_bitmap_get_cardinality(&rows)));
	const auto footer = writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);

	const auto size = PUFFIN_MAGIC.size() + file.blob_size + PUFFIN_MAGIC.size() + footer.size() + sizeof(int32_t) +
	                  sizeof(uint32_t) + PUFFIN_MAGIC.size();
	file.bytes.resize_and_overwrite(size, [&](char *out, size_t) {
		const auto add = [&](std::string_view text) {
			memcpy(out, text.data(), text.size());
			out += text.size();
		};
		const auto add_number = [&](uint32_t number) {
			Store<uint32_t>(number, data_ptr_cast(out));
			out += sizeof(number);
		};
		add(PUFFIN_MAGIC);
		add_number(BSwap(static_cast<uint32_t>(vector_size)));
		const auto *vector = const_data_ptr_cast(out);
		add(VECTOR_MAGIC);
		out += roaring::api::roaring64_bitmap_portable_serialize(&rows, out);
		add_number(BSwap(Checksum(vector, vector_size)));
		add(PUFFIN_MAGIC);
		add(footer);
		add_number(static_cast<uint32_t>(footer.size()));
		add_number(0);
		add(PUFFIN_MAGIC);
		return size;
	});
	return file;
}

} // namespace duckdb
