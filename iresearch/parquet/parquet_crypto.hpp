//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_crypto.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdint.h>
#include <string>

#include "parquet_types.h"
#include "iresearch/common/allocator.hpp"
#include "iresearch/common/encryption_state.hpp"
#include "iresearch/common/encryption_functions.hpp"
#include "iresearch/storage/object_cache.hpp"
#include "iresearch/common/optional_idx.hpp"
#include <memory>
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/value.hpp"

namespace duckdb {
class ParquetAdditionalAuthenticatedData;
class ClientContext;
class Deserializer;
class EncryptionUtil;
class Serializer;
struct FunctionParameters;

class ThriftFileTransport;
class WriteStream;
using duckdb_parquet::PageType;
class BufferedFileWriter;

class ParquetKeys : public ObjectCacheEntry {
public:
	static ParquetKeys &Get(ClientContext &context);

public:
	void AddKey(const std::string &key_name, const std::string &key);
	bool HasKey(const std::string &key_name) const;
	const std::string &GetKey(const std::string &key_name) const;

public:
	static std::string ObjectType();
	std::string GetObjectType() override;
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx {};
	}

private:
	irs::containers::NodeHashMap<std::string, std::string> keys;
};

struct CryptoMetaData {
	CryptoMetaData(irs::TrackedAllocator<> allocator);
	void Initialize(std::string_view unique_file_identifier_p, int16_t row_group_ordinal = -1,
	                int16_t column_ordinal = -1, int8_t module = -1, int16_t page_ordinal = -1);
	void ClearAdditionalAuthenticatedData();
	void SetModule(int8_t module_p);
	bool IsEmpty() const;

public:
	std::string unique_file_identifier = "";
	int8_t module;
	int16_t row_group_ordinal;
	int16_t column_ordinal;
	int16_t page_ordinal;

public:
	std::unique_ptr<ParquetAdditionalAuthenticatedData> additional_authenticated_data;
};

class ParquetAdditionalAuthenticatedData : public AdditionalAuthenticatedData {
public:
	explicit ParquetAdditionalAuthenticatedData(irs::TrackedAllocator<> allocator);
	~ParquetAdditionalAuthenticatedData() override;

public:
	idx_t GetPrefixSize() const;
	void Rewind() const;
	void WriteParquetAAD(const CryptoMetaData &crypto_meta_data);

private:
	void WritePrefix(const std::string &prefix);
	void WriteSuffix(const CryptoMetaData &crypto_meta_data);

private:
	optional_idx additional_authenticated_data_prefix_size;
};

class ParquetEncryptionConfig {
public:
	explicit ParquetEncryptionConfig();
	ParquetEncryptionConfig(ClientContext &context, const Value &arg);
	ParquetEncryptionConfig(std::string footer_key);

public:
	static std::shared_ptr<ParquetEncryptionConfig> Create(ClientContext &context, const Value &arg);
	const std::string &GetFooterKey() const;

public:
	void Serialize(Serializer &serializer) const;
	static std::shared_ptr<ParquetEncryptionConfig> Deserialize(Deserializer &deserializer);

private:
	//! The encryption key used for the footer
	std::string footer_key;
	//! Mapping from column name to key name
	irs::containers::NodeHashMap<std::string, std::string> column_keys;
};

class ParquetCrypto {
public:
	//! Encrypted modules
	static constexpr idx_t LENGTH_BYTES = 4;
	static constexpr idx_t NONCE_BYTES = 12;
	static constexpr idx_t TAG_BYTES = 16;

	//! Block size we encrypt/decrypt
	static constexpr idx_t CRYPTO_BLOCK_SIZE = 4096;
	static constexpr idx_t BLOCK_SIZE = 16;

	// Module types for encryption
	static constexpr int8_t FOOTER = 0;
	static constexpr int8_t COLUMN_METADATA = 1;
	static constexpr int8_t DATA_PAGE = 2;
	static constexpr int8_t DICTIONARY_PAGE = 3;
	static constexpr int8_t DATA_PAGE_HEADER = 4;
	static constexpr int8_t DICTIONARY_PAGE_HEADER = 5;
	static constexpr int8_t COLUMN_INDEX = 6;
	static constexpr int8_t OFFSET_INDEX = 7;
	static constexpr int8_t BLOOM_FILTER_HEADER = 8;
	static constexpr int8_t BLOOM_FILTER_BITSET = 9;

	// Standard AAD length for file
	static constexpr int32_t UNIQUE_FILE_ID_LEN = 8;
	// Maximum Parquet AAD suffix bytes
	static constexpr int32_t AAD_MAX_SUFFIX_BYTES = 7;

public:
	//! Decrypts the module at the transport's location
	static AllocatedData ReadPlain(ThriftFileTransport &transport, const std::string &key,
	                               const EncryptionUtil &encryption_util_p, const CryptoMetaData &crypto_meta_data);
	//! Decrypts the module at the transport's location into [buffer_size] bytes
	static uint32_t ReadData(ThriftFileTransport &transport, const data_ptr_t buffer, const uint32_t buffer_size,
	                         const std::string &key, const EncryptionUtil &encryption_util_p,
	                         const CryptoMetaData &crypto_meta_data);
	//! Encrypts [buffer_size] bytes into a module written to [out]
	static uint32_t WriteData(WriteStream &out, const const_data_ptr_t buffer, const uint32_t buffer_size,
	                          const std::string &key, const EncryptionUtil &encryption_util_p);
	//! The unique file identifier of the algorithm a file is encrypted with
	static std::string_view UniqueFileIdentifier(const duckdb_parquet::EncryptionAlgorithm &encryption_algorithm);

public:
	static void AddKey(ClientContext &context, const FunctionParameters &parameters);
	static bool ValidKey(const std::string &key);

public:
	static int8_t GetModuleHeader(const duckdb_parquet::ColumnChunk &chunk, uint16_t page_ordinal);
	static int8_t GetModule(const duckdb_parquet::ColumnChunk &chunk, PageType::type page_type, uint16_t page_ordinal);
	static int16_t GetFinalPageOrdinal(const duckdb_parquet::ColumnChunk &chunk, uint8_t module, uint16_t page_ordinal);
	static void GenerateAdditionalAuthenticatedData(irs::TrackedAllocator<> allocator, CryptoMetaData &aad_crypto_metadata);
	static std::unique_ptr<ParquetAdditionalAuthenticatedData> GenerateFooterAAD(irs::TrackedAllocator<> allocator,
	                                                                        const std::string &unique_file_identifier);
};

} // namespace duckdb
