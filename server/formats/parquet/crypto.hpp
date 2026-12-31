////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>
#include <stdint.h>

#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"

namespace duckdb {

class ParquetAdditionalAuthenticatedData;
class ClientContext;
struct FunctionParameters;

class ThriftFileTransport;
using duckdb_parquet::PageType;
class Allocator;

class ParquetKeys {
 public:
  static std::shared_ptr<ParquetKeys> Get(ClientContext& context);

 public:
  void AddKey(const std::string& key_name, const std::string& key);
  std::string GetKey(const std::string& key_name) const;

 private:
  mutable absl::Mutex mutex;
  irs::containers::FlatHashMap<std::string, std::string> keys
    ABSL_GUARDED_BY(mutex);
};

struct ParquetModule {
  int8_t type;
  optional_idx row_group;
  optional_idx column;
  optional_idx page;
};

struct CryptoMetaData {
  CryptoMetaData(Allocator& allocator);
  void Initialize(std::string_view unique_file_identifier_p,
                  int16_t row_group_ordinal = -1, int16_t column_ordinal = -1,
                  int8_t module = -1, int16_t page_ordinal = -1);
  void ClearAdditionalAuthenticatedData() {
    additional_authenticated_data = nullptr;
  }
  void SetModule(int8_t module_p) { module = module_p; }
  std::string AuthenticatedData(const ParquetModule& written);
  bool IsEmpty() const { return unique_file_identifier.empty(); }

 public:
  std::string unique_file_identifier;
  int8_t module;
  int16_t row_group_ordinal;
  int16_t column_ordinal;
  int16_t page_ordinal;

 public:
  std::unique_ptr<ParquetAdditionalAuthenticatedData>
    additional_authenticated_data;
};

class ParquetAdditionalAuthenticatedData {
 public:
  explicit ParquetAdditionalAuthenticatedData(Allocator& allocator)
    : additional_authenticated_data(allocator, INITIAL_CAPACITY) {}

 public:
  const_data_ptr_t data() const {
    return additional_authenticated_data.GetData();
  }
  idx_t size() const { return additional_authenticated_data.GetPosition(); }
  idx_t GetPrefixSize() const;
  void Rewind() { additional_authenticated_data.SetPosition(GetPrefixSize()); }
  void WriteParquetAAD(const CryptoMetaData& crypto_meta_data);

 private:
  template<typename T>
  void WriteData(const T& val) {
    additional_authenticated_data.WriteData(const_data_ptr_cast(&val),
                                            sizeof(val));
  }
  void WritePrefix(const std::string& prefix);
  void WriteSuffix(const CryptoMetaData& crypto_meta_data);

 private:
  static constexpr idx_t INITIAL_CAPACITY = 32;

  MemoryStream additional_authenticated_data;
  optional_idx additional_authenticated_data_prefix_size;
};

class ParquetEncryptionConfig {
 public:
  ParquetEncryptionConfig(ClientContext& context, const Value& arg);
  ParquetEncryptionConfig(std::string footer_key_p)
    : footer_key(std::move(footer_key_p)) {}

 public:
  static std::shared_ptr<ParquetEncryptionConfig> Create(ClientContext& context,
                                                         const Value& arg) {
    return std::make_shared<ParquetEncryptionConfig>(context, arg);
  }
  const std::string& GetFooterKey() const { return footer_key; }

 private:
  //! The encryption key used for the footer
  std::string footer_key;
};

class ParquetCrypto {
 public:
  //! Encrypted modules
  static constexpr idx_t LENGTH_BYTES = 4;
  static constexpr idx_t NONCE_BYTES = 12;
  static constexpr idx_t TAG_BYTES = 16;
  static constexpr uint32_t FRAMING_BYTES =
    LENGTH_BYTES + NONCE_BYTES + TAG_BYTES;

  // Module types for encryption
  static constexpr int8_t FOOTER = 0;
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

 public:
  //! Decrypts the module at the transport's location
  static AllocatedData ReadPlain(ThriftFileTransport& transport,
                                 const std::string& key,
                                 const CryptoMetaData& crypto_meta_data);
  //! Decrypts the module at the transport's location into [buffer_size] bytes
  static uint32_t ReadData(ThriftFileTransport& transport,
                           const data_ptr_t buffer, const uint32_t buffer_size,
                           const std::string& key,
                           const CryptoMetaData& crypto_meta_data);
  //! Encrypts [plain] into a module of FRAMING_BYTES more at [out]
  static void Encrypt(std::span<const data_t> plain, const std::string& key,
                      std::string_view authenticated_data, data_ptr_t out);
  static std::string NewFileIdentifier();
  //! The AAD prefix that a file stores and its own identifier
  static std::string UniqueFileIdentifier(
    const duckdb_parquet::EncryptionAlgorithm& encryption_algorithm);
  static bool EncryptsColumn(std::string_view unique_file_identifier,
                             const duckdb_parquet::ColumnChunk& column) {
    return column.__isset.crypto_metadata || unique_file_identifier.empty();
  }

 public:
  static void AddKey(ClientContext& context,
                     const FunctionParameters& parameters);
  static bool ValidKey(const std::string& key);

 public:
  static int8_t GetModuleHeader(const duckdb_parquet::ColumnChunk& chunk,
                                uint16_t page_ordinal);
  static int8_t GetModule(const duckdb_parquet::ColumnChunk& chunk,
                          PageType::type page_type);
  static int16_t GetFinalPageOrdinal(const duckdb_parquet::ColumnChunk& chunk,
                                     uint8_t module, uint16_t page_ordinal);
  static void GenerateAdditionalAuthenticatedData(
    Allocator& allocator, CryptoMetaData& aad_crypto_metadata);
};

}  // namespace duckdb
