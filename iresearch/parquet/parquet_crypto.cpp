#include "iresearch/parquet/parquet_crypto.hpp"

#include <string.h>
#include <memory>
#include <utility>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/common/encryption_functions.hpp"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/common/encryption_state.hpp"
#include "iresearch/common/encryption_types.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/serializer/memory_stream.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types.hpp"
#include <vector>
#include "iresearch/function/function.hpp"
#include "iresearch/parquet/thrift_tools.hpp"

namespace duckdb {
class ClientContext;
} // namespace duckdb

using duckdb_parquet::ColumnChunk;

namespace duckdb {

ParquetKeys &ParquetKeys::Get(ClientContext &context) {
	auto &cache = ObjectCache::GetObjectCache(context);
	return *cache.GetOrCreate<ParquetKeys>(ParquetKeys::ObjectType());
}

void ParquetKeys::AddKey(const std::string &key_name, const std::string &key) {
	keys[key_name] = key;
}

bool ParquetKeys::HasKey(const std::string &key_name) const {
	return keys.find(key_name) != keys.end();
}

const std::string &ParquetKeys::GetKey(const std::string &key_name) const {
	D_ASSERT(HasKey(key_name));
	return keys.at(key_name);
}

std::string ParquetKeys::ObjectType() {
	return "parquet_keys";
}

std::string ParquetKeys::GetObjectType() {
	return ObjectType();
}

ParquetAdditionalAuthenticatedData::ParquetAdditionalAuthenticatedData(Allocator &allocator)
    : AdditionalAuthenticatedData(allocator) {
}

ParquetAdditionalAuthenticatedData::~ParquetAdditionalAuthenticatedData() = default;

idx_t ParquetAdditionalAuthenticatedData::GetPrefixSize() const {
	if (!additional_authenticated_data_prefix_size.IsValid()) {
		return 0;
	}
	return additional_authenticated_data_prefix_size.GetIndex();
}

void ParquetAdditionalAuthenticatedData::Rewind() const {
	additional_authenticated_data->SetPosition(GetPrefixSize());
}

void ParquetAdditionalAuthenticatedData::WriteParquetAAD(const CryptoMetaData &crypto_meta_data) {
	// For the parquet encryption spec, additional authenticated data (AAD) consists of:
	// (1) a unique prefix constructed by:
	// an optional aad-prefix (arbitrary length -- ignored for now)
	// + a unique file identifier (default 8 bytes)
	if (GetPrefixSize() == 0) {
		WritePrefix(crypto_meta_data.unique_file_identifier);
	}
	// (2) a suffix, which length varies according to the module type, consisting of:
	// + module type (1 byte)
	// + row group ordinal (2 bytes, optional)
	// + column ordinal (2 bytes, optional)
	// + page ordinal (2 bytes, optional)
	WriteSuffix(crypto_meta_data);
}

void ParquetAdditionalAuthenticatedData::WritePrefix(const std::string &prefix) {
	if (prefix.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Prefix for Additional Authenticated Data is empty"));
	}
	WriteStringData(prefix);
	additional_authenticated_data_prefix_size = additional_authenticated_data->GetPosition();
}

void ParquetAdditionalAuthenticatedData::WriteSuffix(const CryptoMetaData &crypto_meta_data) {
	if (!additional_authenticated_data_prefix_size.IsValid()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Prefix for Parquet additional authenticated data is not set"));
	}

	if (crypto_meta_data.module < 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Parquet Crypto Module not initialized"));
	}
	WriteData<int8_t>(crypto_meta_data.module);

	if (crypto_meta_data.row_group_ordinal < 0) {
		if (crypto_meta_data.module != ParquetCrypto::FOOTER) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Parquet Encryption: Row group not initialized"));
		}
		// Footer
		return;
	}
	WriteData<int16_t>(crypto_meta_data.row_group_ordinal);

	if (crypto_meta_data.column_ordinal < 0) {
		return;
	}
	WriteData<int16_t>(crypto_meta_data.column_ordinal);

	if (crypto_meta_data.page_ordinal < 0) {
		return;
	}
	WriteData<int16_t>(crypto_meta_data.page_ordinal);
}

ParquetEncryptionConfig::ParquetEncryptionConfig() {
}

ParquetEncryptionConfig::ParquetEncryptionConfig(std::string footer_key_p) : footer_key(std::move(footer_key_p)) {
}

ParquetEncryptionConfig::ParquetEncryptionConfig(ClientContext &context, const Value &arg) {
	if (arg.type().id() != LogicalTypeId::STRUCT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Parquet encryption_config must be of type STRUCT"));
	}
	const auto &child_types = StructType::GetChildTypes(arg.type());
	auto &children = StructValue::GetChildren(arg);
	const auto &keys = ParquetKeys::Get(context);
	for (idx_t i = 0; i < StructType::GetChildCount(arg.type()); i++) {
		auto &struct_key = child_types[i].first;
		if (struct_key == "footer_key") {
			const auto footer_key_name = StringValue::Get(children[i].DefaultCastAs(LogicalType::VARCHAR));
			if (!keys.HasKey(footer_key_name)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT),
				                ERR_MSG("No key with name \"", footer_key_name,
				                        "\" exists. Add it with PRAGMA add_parquet_key('<key_name>','<key>');"));
			}
			// footer key name provided - read the key from the config
			const auto &keys = ParquetKeys::Get(context);
			footer_key = keys.GetKey(footer_key_name);
		} else if (struct_key == "footer_key_value") {
			footer_key = StringValue::Get(children[i].DefaultCastAs(LogicalType::BLOB));
			if (!ParquetCrypto::ValidKey(footer_key)) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
				    ERR_MSG("Invalid AES key. Must have a length of 128, 192, or 256 bits (16, 24, or 32 bytes)"));
			}
		} else if (struct_key == "column_keys") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Parquet encryption_config column_keys not yet implemented"));
		} else {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Unknown key in encryption_config ", SQLQuotedIdentifier::ToString(struct_key)));
		}
	}
}

std::shared_ptr<ParquetEncryptionConfig> ParquetEncryptionConfig::Create(ClientContext &context, const Value &arg) {
	return std::shared_ptr<ParquetEncryptionConfig>(new ParquetEncryptionConfig(context, arg));
}

const std::string &ParquetEncryptionConfig::GetFooterKey() const {
	return footer_key;
}

//! Decrypts one module read from a transport: its length, its nonce, its ciphertext and its tag
class DecryptionTransport {
public:
	DecryptionTransport(ThriftFileTransport &trans_p, const std::string &key, const EncryptionUtil &encryption_util_p,
	                    const CryptoMetaData &crypto_meta_data)
	    : trans(trans_p), read_buffer_size(0), read_buffer_offset(0) {
		auto metadata = std::make_unique<EncryptionStateMetadata>(EncryptionTypes::GCM, key.size(),
		                                                   EncryptionTypes::EncryptionVersion::NONE);
		aes = encryption_util_p.CreateEncryptionState(std::move(metadata));
		Initialize(key, crypto_meta_data);
	}

	void Read(uint8_t *buf, uint32_t len) {
		if (len > transport_remaining - ParquetCrypto::TAG_BYTES + read_buffer_size - read_buffer_offset) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("Too many bytes requested from crypto buffer"));
		}

		while (len != 0) {
			if (read_buffer_offset == read_buffer_size) {
				ReadBlock(buf);
			}
			const auto next = MinValue(read_buffer_size - read_buffer_offset, len);
			read_buffer_offset += next;
			buf += next;
			len -= next;
		}
	}

	uint32_t Finalize() {
		if (read_buffer_offset != read_buffer_size) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("DecryptionTransport::Finalize was called with bytes remaining in read buffer: \n"
			                        "read buffer offset: ",
			                        read_buffer_offset, ", read buffer size: ", read_buffer_size));
		}

		data_t computed_tag[ParquetCrypto::TAG_BYTES];
		transport_remaining -= trans.read(computed_tag, ParquetCrypto::TAG_BYTES);
		aes->Finalize(read_buffer, 0, computed_tag, ParquetCrypto::TAG_BYTES);

		if (transport_remaining != 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
			                ERR_MSG("Encoded ciphertext length differs from actual ciphertext length"));
		}

		return ParquetCrypto::LENGTH_BYTES + total_bytes;
	}

	AllocatedData ReadAll() {
		D_ASSERT(transport_remaining == total_bytes - ParquetCrypto::NONCE_BYTES);
		auto result = Allocator::DefaultAllocator().Allocate(transport_remaining - ParquetCrypto::TAG_BYTES);
		Read(result.get(), transport_remaining - ParquetCrypto::TAG_BYTES);
		Finalize();
		return result;
	}

private:
	void Initialize(const std::string &key, const CryptoMetaData &crypto_meta_data) {
		data_t length_buf[ParquetCrypto::LENGTH_BYTES];
		trans.read(length_buf, ParquetCrypto::LENGTH_BYTES);
		total_bytes = Load<uint32_t>(length_buf);
		transport_remaining = total_bytes;
		transport_remaining -= trans.read(nonce.data(), nonce.total_size());
		if (!crypto_meta_data.IsEmpty()) {
			aes->InitializeDecryption(nonce, reinterpret_cast<const_data_ptr_t>(key.data()),
			                          crypto_meta_data.additional_authenticated_data->data(),
			                          crypto_meta_data.additional_authenticated_data->size());
			crypto_meta_data.additional_authenticated_data->Rewind();
		} else {
			aes->InitializeDecryption(nonce, reinterpret_cast<const_data_ptr_t>(key.data()));
		}
	}

	void ReadBlock(uint8_t *buf) {
		read_buffer_size = MinValue(ParquetCrypto::CRYPTO_BLOCK_SIZE, transport_remaining - ParquetCrypto::TAG_BYTES);
		transport_remaining -= trans.read(read_buffer + ParquetCrypto::BLOCK_SIZE, read_buffer_size);
#ifdef DEBUG
		auto size = aes->Process(read_buffer + ParquetCrypto::BLOCK_SIZE, read_buffer_size, buf,
		                         ParquetCrypto::CRYPTO_BLOCK_SIZE + ParquetCrypto::BLOCK_SIZE);
		D_ASSERT(size == read_buffer_size);
#else
		aes->Process(read_buffer + ParquetCrypto::BLOCK_SIZE, read_buffer_size, buf,
		             ParquetCrypto::CRYPTO_BLOCK_SIZE + ParquetCrypto::BLOCK_SIZE);
#endif
		read_buffer_offset = 0;
	}

private:
	ThriftFileTransport &trans;

	std::shared_ptr<EncryptionState> aes;

	data_t read_buffer[ParquetCrypto::CRYPTO_BLOCK_SIZE + ParquetCrypto::BLOCK_SIZE];
	uint32_t read_buffer_size;
	uint32_t read_buffer_offset;

	uint32_t total_bytes;
	uint32_t transport_remaining;
	EncryptionNonce nonce;
};

AllocatedData ParquetCrypto::ReadPlain(ThriftFileTransport &transport, const std::string &key,
                                       const EncryptionUtil &encryption_util_p,
                                       const CryptoMetaData &crypto_meta_data) {
	DecryptionTransport decryption(transport, key, encryption_util_p, crypto_meta_data);
	return decryption.ReadAll();
}

uint32_t ParquetCrypto::ReadData(ThriftFileTransport &transport, const data_ptr_t buffer, const uint32_t buffer_size,
                                 const std::string &key, const EncryptionUtil &encryption_util_p,
                                 const CryptoMetaData &crypto_meta_data) {
	DecryptionTransport decryption(transport, key, encryption_util_p, crypto_meta_data);
	decryption.Read(buffer, buffer_size);
	return decryption.Finalize();
}

uint32_t ParquetCrypto::WriteData(WriteStream &out, const const_data_ptr_t buffer, const uint32_t buffer_size,
                                  const std::string &key, const EncryptionUtil &encryption_util_p) {
	auto metadata =
	    std::make_unique<EncryptionStateMetadata>(EncryptionTypes::GCM, key.size(), EncryptionTypes::EncryptionVersion::NONE);
	auto aes = encryption_util_p.CreateEncryptionState(std::move(metadata));
	EncryptionNonce nonce;
	aes->GenerateRandomData(nonce.data(), nonce.size());
	aes->InitializeEncryption(nonce, reinterpret_cast<const_data_ptr_t>(key.data()));

	const uint32_t total_length = ParquetCrypto::NONCE_BYTES + buffer_size + ParquetCrypto::TAG_BYTES;
	out.WriteData(const_data_ptr_cast(&total_length), ParquetCrypto::LENGTH_BYTES);
	out.WriteData(nonce.data(), ParquetCrypto::NONCE_BYTES);

	data_t aes_buffer[ParquetCrypto::CRYPTO_BLOCK_SIZE];
	for (idx_t pos = 0; pos < buffer_size; pos += ParquetCrypto::CRYPTO_BLOCK_SIZE) {
		const auto next = MinValue<idx_t>(buffer_size - pos, ParquetCrypto::CRYPTO_BLOCK_SIZE);
		const auto write_size = aes->Process(buffer + pos, next, aes_buffer, ParquetCrypto::CRYPTO_BLOCK_SIZE);
		out.WriteData(aes_buffer, write_size);
	}

	data_t tag[ParquetCrypto::TAG_BYTES];
	const auto write_size = aes->Finalize(aes_buffer, 0, tag, ParquetCrypto::TAG_BYTES);
	out.WriteData(aes_buffer, write_size);
	out.WriteData(tag, ParquetCrypto::TAG_BYTES);

	return ParquetCrypto::LENGTH_BYTES + total_length;
}

std::string_view ParquetCrypto::UniqueFileIdentifier(const duckdb_parquet::EncryptionAlgorithm &encryption_algorithm) {
	if (encryption_algorithm.__isset.AES_GCM_V1) {
		return encryption_algorithm.AES_GCM_V1.aad_file_unique;
	}
	if (encryption_algorithm.__isset.AES_GCM_CTR_V1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("File is encrypted with AES_GCM_CTR_V1, which is not supported"));
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("File is encrypted but no encryption algorithm is set"));
}

int8_t ParquetCrypto::GetModuleHeader(const ColumnChunk &chunk, uint16_t page_ordinal) {
	if (page_ordinal > 0) {
		// always return data page header if ordinal > 0
		return DATA_PAGE_HEADER;
	}
	// There is at maximum 1 dictionary, index or bf filter page header per column chunk
	if (chunk.meta_data.__isset.dictionary_page_offset) {
		return DICTIONARY_PAGE_HEADER;
	} else if (chunk.meta_data.__isset.index_page_offset) {
		return OFFSET_INDEX;
	} else if (chunk.meta_data.__isset.bloom_filter_offset) {
		return ParquetCrypto::BLOOM_FILTER_HEADER;
	}

	return DATA_PAGE_HEADER;
}

int8_t ParquetCrypto::GetModule(const ColumnChunk &chunk, PageType::type page_type, uint16_t page_ordinal) {
	if (chunk.meta_data.__isset.bloom_filter_offset && page_ordinal == 0) {
		// return bitset if it is the first page ordinal
		return ParquetCrypto::BLOOM_FILTER_BITSET;
	}

	switch (page_type) {
	case PageType::DATA_PAGE:
	case PageType::DATA_PAGE_V2:
		return DATA_PAGE;
	case PageType::DICTIONARY_PAGE:
		return DICTIONARY_PAGE;
	case PageType::INDEX_PAGE:
		if (chunk.meta_data.__isset.index_page_offset) {
			return OFFSET_INDEX;
		}
		return COLUMN_INDEX;
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT), ERR_MSG("Module not found"));
	}
}

int16_t ParquetCrypto::GetFinalPageOrdinal(const ColumnChunk &chunk, uint8_t module, uint16_t page_ordinal) {
	switch (module) {
	case DATA_PAGE_HEADER:
		if (chunk.meta_data.__isset.dictionary_page_offset) {
			page_ordinal -= 1;
		} else if (chunk.meta_data.__isset.index_page_offset) {
			page_ordinal -= 1;
		} else if (chunk.meta_data.__isset.bloom_filter_offset) {
			page_ordinal -= 1;
		}
		return NumericCast<int16_t>(page_ordinal);
	case DATA_PAGE:
		return NumericCast<int16_t>(page_ordinal);
	default:
		// All modules except DataPage(Header) are -1 (absent)
		return -1;
	}
}

void ParquetCrypto::GenerateAdditionalAuthenticatedData(Allocator &allocator, CryptoMetaData &aad_crypto_metadata) {
	if (aad_crypto_metadata.IsEmpty()) {
		// no aad, old duckdb-parquet crypto implementation
		aad_crypto_metadata.ClearAdditionalAuthenticatedData();
		return;
	}
	aad_crypto_metadata.additional_authenticated_data->WriteParquetAAD(aad_crypto_metadata);
}

bool ParquetCrypto::ValidKey(const std::string &key) {
	switch (key.size()) {
	case 16:
	case 24:
	case 32:
		return true;
	default:
		return false;
	}
}

static std::string Base64Decode(const std::string &key) {
	return Blob::FromBase64(key);
}

void ParquetCrypto::AddKey(ClientContext &context, const FunctionParameters &parameters) {
	if (parameters.values[0].IsNull() || parameters.values[1].IsNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
		                ERR_MSG("add_parquet_key: key name and key cannot be NULL"));
	}
	const auto &key_name = StringValue::Get(parameters.values[0]);
	const auto &key = StringValue::Get(parameters.values[1]);

	auto &keys = ParquetKeys::Get(context);
	if (ValidKey(key)) {
		keys.AddKey(key_name, key);
	} else {
		std::string decoded_key;
		try {
			decoded_key = Base64Decode(key);
		} catch (const irs::SqlException &e) {
			if (e.Error().errcode != ERRCODE_INVALID_PARAMETER_VALUE) {
				throw;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid AES key. Not a plain AES key NOR a base64 encoded string"));
		}
		if (!ValidKey(decoded_key)) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Invalid AES key. Must have a length of 128, 192, or 256 bits (16, 24, or 32 bytes)"));
		}
		keys.AddKey(key_name, decoded_key);
	}
}

CryptoMetaData::CryptoMetaData(Allocator &allocator) {
	additional_authenticated_data = std::make_unique<ParquetAdditionalAuthenticatedData>(allocator);
}

void CryptoMetaData::Initialize(std::string_view unique_file_identifier_p, int16_t row_group_ordinal_p,
                                int16_t column_ordinal_p, int8_t module_p, int16_t page_ordinal_p) {
	if (unique_file_identifier_p.empty()) {
		// aad not used for encryption
		// this happens with old duckdb-parquet encryption
		return;
	}
	unique_file_identifier = unique_file_identifier_p;
	module = module_p;
	row_group_ordinal = row_group_ordinal_p;
	column_ordinal = column_ordinal_p;
	page_ordinal = page_ordinal_p;
}

void CryptoMetaData::SetModule(int8_t module_p) {
	module = module_p;
}

void CryptoMetaData::ClearAdditionalAuthenticatedData() {
	additional_authenticated_data = nullptr;
}

bool CryptoMetaData::IsEmpty() const {
	return unique_file_identifier.empty();
}

} // namespace duckdb
