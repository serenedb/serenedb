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

#include "server/formats/parquet/crypto.hpp"

#include <openssl/evp.h>
#include <openssl/rand.h>
#include <string.h>

#include <array>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "server/function/function.hpp"

using duckdb_parquet::ColumnChunk;

namespace duckdb {

std::shared_ptr<ParquetKeys> ParquetKeys::Get(ClientContext& context) {
  return GlobalObjectCache::Get().GetOrCreate<ParquetKeys>(
    irs::Runtime::Get().Objects());
}

void ParquetKeys::AddKey(const std::string& key_name, const std::string& key) {
  const absl::MutexLock guard(mutex);
  keys[key_name] = key;
}

std::string ParquetKeys::GetKey(const std::string& key_name) const {
  const absl::ReaderMutexLock guard(mutex);
  const auto it = keys.find(key_name);
  if (it == keys.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                    ERR_MSG("No key with name \"", key_name,
                            "\" exists. Add it with PRAGMA "
                            "add_parquet_key('<key_name>','<key>');"));
  }
  return it->second;
}

ParquetAdditionalAuthenticatedData::ParquetAdditionalAuthenticatedData(
  Allocator& allocator)
  : additional_authenticated_data(allocator, INITIAL_CAPACITY) {}

const_data_ptr_t ParquetAdditionalAuthenticatedData::data() const {
  return additional_authenticated_data.GetData();
}

idx_t ParquetAdditionalAuthenticatedData::size() const {
  return additional_authenticated_data.GetPosition();
}

idx_t ParquetAdditionalAuthenticatedData::GetPrefixSize() const {
  if (!additional_authenticated_data_prefix_size.IsValid()) {
    return 0;
  }
  return additional_authenticated_data_prefix_size.GetIndex();
}

void ParquetAdditionalAuthenticatedData::Rewind() {
  additional_authenticated_data.SetPosition(GetPrefixSize());
}

void ParquetAdditionalAuthenticatedData::WriteParquetAAD(
  const CryptoMetaData& crypto_meta_data) {
  // For the parquet encryption spec, additional authenticated data (AAD)
  // consists of: (1) a unique prefix constructed by: an optional aad-prefix
  // (arbitrary length -- ignored for now)
  // + a unique file identifier (default 8 bytes)
  if (GetPrefixSize() == 0) {
    WritePrefix(crypto_meta_data.unique_file_identifier);
  }
  // (2) a suffix, which length varies according to the module type, consisting
  // of:
  // + module type (1 byte)
  // + row group ordinal (2 bytes, optional)
  // + column ordinal (2 bytes, optional)
  // + page ordinal (2 bytes, optional)
  WriteSuffix(crypto_meta_data);
}

void ParquetAdditionalAuthenticatedData::WritePrefix(
  const std::string& prefix) {
  if (prefix.empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Prefix for Additional Authenticated Data is empty"));
  }
  additional_authenticated_data.WriteData(const_data_ptr_cast(prefix.data()),
                                          prefix.size());
  additional_authenticated_data_prefix_size =
    additional_authenticated_data.GetPosition();
}

void ParquetAdditionalAuthenticatedData::WriteSuffix(
  const CryptoMetaData& crypto_meta_data) {
  if (!additional_authenticated_data_prefix_size.IsValid()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Prefix for Parquet additional authenticated data is not set"));
  }

  if (crypto_meta_data.module < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Parquet Crypto Module not initialized"));
  }
  WriteData<int8_t>(crypto_meta_data.module);

  if (crypto_meta_data.row_group_ordinal < 0) {
    if (crypto_meta_data.module != ParquetCrypto::FOOTER) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Parquet Encryption: Row group not initialized"));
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

ParquetEncryptionConfig::ParquetEncryptionConfig(std::string footer_key_p)
  : footer_key(std::move(footer_key_p)) {}

ParquetEncryptionConfig::ParquetEncryptionConfig(ClientContext& context,
                                                 const Value& arg) {
  if (arg.type().id() != LogicalTypeId::STRUCT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Parquet encryption_config must be of type STRUCT"));
  }
  const auto& child_types = StructType::GetChildTypes(arg.type());
  auto& children = StructValue::GetChildren(arg);
  const auto keys = ParquetKeys::Get(context);
  for (idx_t i = 0; i < StructType::GetChildCount(arg.type()); i++) {
    auto& struct_key = child_types[i].first;
    const bool is_key =
      struct_key == "footer_key" || struct_key == "footer_key_value";
    if (is_key && children[i].IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(struct_key.GetIdentifierName(),
                              " in encryption_config cannot be NULL"));
    }
    if (struct_key == "footer_key") {
      const auto footer_key_name =
        StringValue::Get(children[i].DefaultCastAs(LogicalType::VARCHAR));
      footer_key = keys->GetKey(footer_key_name);
    } else if (struct_key == "footer_key_value") {
      footer_key =
        StringValue::Get(children[i].DefaultCastAs(LogicalType::BLOB));
    } else if (struct_key == "column_keys") {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Parquet encryption_config column_keys not yet implemented"));
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Unknown key in encryption_config ",
                              SQLQuotedIdentifier::ToString(struct_key)));
    }
  }
}

std::shared_ptr<ParquetEncryptionConfig> ParquetEncryptionConfig::Create(
  ClientContext& context, const Value& arg) {
  return std::shared_ptr<ParquetEncryptionConfig>(
    new ParquetEncryptionConfig(context, arg));
}

const std::string& ParquetEncryptionConfig::GetFooterKey() const {
  return footer_key;
}

namespace {

const EVP_CIPHER* AesGcmCipher(const std::string& key) {
  switch (key.size()) {
    case 16:
      return EVP_aes_128_gcm();
    case 24:
      return EVP_aes_192_gcm();
    case 32:
      return EVP_aes_256_gcm();
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid AES key length for GCM"));
  }
}

class AesGcm {
 public:
  enum class Direction : uint8_t {
    Decrypt,
    Encrypt,
  };

  AesGcm(Direction direction, const std::string& key, const_data_ptr_t nonce,
         std::span<const data_t> aad)
    : context(EVP_CIPHER_CTX_new()), encrypt(direction == Direction::Encrypt) {
    const auto cipher = AesGcmCipher(key);
    if (!context || EVP_CipherInit_ex2(context.get(), cipher,
                                       const_data_ptr_cast(key.data()), nonce,
                                       encrypt, nullptr) != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to initialize AES-GCM"));
    }
    int size = 0;
    if (!aad.empty() &&
        EVP_CipherUpdate(context.get(), nullptr, &size, aad.data(),
                         NumericCast<int>(aad.size())) != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Failed to authenticate the additional data of AES-GCM"));
    }
  }

  void Process(const_data_ptr_t in, idx_t size, data_ptr_t out) {
    int written = 0;
    if (EVP_CipherUpdate(context.get(), out, &written, in,
                         NumericCast<int>(size)) != 1 ||
        NumericCast<idx_t>(written) != size) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("AES-GCM failed"));
    }
  }

  void Finalize(data_ptr_t tag) {
    const auto tag_size = NumericCast<int>(ParquetCrypto::TAG_BYTES);
    if (!encrypt && EVP_CIPHER_CTX_ctrl(context.get(), EVP_CTRL_GCM_SET_TAG,
                                        tag_size, tag) != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to set the AES-GCM tag"));
    }
    int written = 0;
    if (EVP_CipherFinal_ex(context.get(), nullptr, &written) != 1) {
      if (!encrypt) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Computed AES tag differs from read AES tag, "
                                "are you using the right key?"));
      }
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to finalize AES-GCM"));
    }
    if (encrypt && EVP_CIPHER_CTX_ctrl(context.get(), EVP_CTRL_GCM_GET_TAG,
                                       tag_size, tag) != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Failed to get the AES-GCM tag"));
    }
  }

 private:
  struct ContextDeleter {
    void operator()(EVP_CIPHER_CTX* context) const noexcept {
      EVP_CIPHER_CTX_free(context);
    }
  };

  std::unique_ptr<EVP_CIPHER_CTX, ContextDeleter> context;
  bool encrypt;
};

uint32_t ReadModuleLength(ThriftFileTransport& transport) {
  data_t length[ParquetCrypto::LENGTH_BYTES];
  transport.read(length, ParquetCrypto::LENGTH_BYTES);
  return Load<uint32_t>(length);
}

void DecryptModule(ThriftFileTransport& transport, data_ptr_t buffer,
                   uint32_t buffer_size, const std::string& key,
                   const CryptoMetaData& crypto_meta_data) {
  std::array<data_t, ParquetCrypto::NONCE_BYTES> nonce{};
  transport.read(nonce.data(), ParquetCrypto::NONCE_BYTES);
  std::span<const data_t> aad;
  if (!crypto_meta_data.IsEmpty()) {
    const auto& additional_authenticated_data =
      *crypto_meta_data.additional_authenticated_data;
    aad = {additional_authenticated_data.data(),
           additional_authenticated_data.size()};
  }
  AesGcm aes(AesGcm::Direction::Decrypt, key, nonce.data(), aad);
  if (!crypto_meta_data.IsEmpty()) {
    crypto_meta_data.additional_authenticated_data->Rewind();
  }
  transport.read(buffer, buffer_size);
  aes.Process(buffer, buffer_size, buffer);
  data_t tag[ParquetCrypto::TAG_BYTES];
  transport.read(tag, ParquetCrypto::TAG_BYTES);
  aes.Finalize(tag);
}

}  // namespace

AllocatedData ParquetCrypto::ReadPlain(ThriftFileTransport& transport,
                                       const std::string& key,
                                       const CryptoMetaData& crypto_meta_data) {
  const auto length = ReadModuleLength(transport);
  if (length < NONCE_BYTES + TAG_BYTES) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "Encoded ciphertext length differs from actual ciphertext length"));
  }
  const auto plain_size = length - NONCE_BYTES - TAG_BYTES;
  auto result = Allocator::DefaultAllocator().Allocate(plain_size);
  DecryptModule(transport, result.get(), NumericCast<uint32_t>(plain_size), key,
                crypto_meta_data);
  return result;
}

uint32_t ParquetCrypto::ReadData(ThriftFileTransport& transport,
                                 const data_ptr_t buffer,
                                 const uint32_t buffer_size,
                                 const std::string& key,
                                 const CryptoMetaData& crypto_meta_data) {
  const auto length = ReadModuleLength(transport);
  if (length != NONCE_BYTES + buffer_size + TAG_BYTES) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "Encoded ciphertext length differs from actual ciphertext length"));
  }
  DecryptModule(transport, buffer, buffer_size, key, crypto_meta_data);
  return LENGTH_BYTES + length;
}

uint32_t ParquetCrypto::WriteData(WriteStream& out,
                                  const const_data_ptr_t buffer,
                                  const uint32_t buffer_size,
                                  const std::string& key) {
  std::array<data_t, NONCE_BYTES> nonce{};
  if (RAND_bytes(nonce.data(), NumericCast<int>(nonce.size())) != 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Failed to generate random data from RAND_bytes"));
  }
  AesGcm aes(AesGcm::Direction::Encrypt, key, nonce.data(), {});

  const uint32_t total_length = NONCE_BYTES + buffer_size + TAG_BYTES;
  out.WriteData(const_data_ptr_cast(&total_length), LENGTH_BYTES);
  out.WriteData(nonce.data(), NONCE_BYTES);

  data_t aes_buffer[CRYPTO_BLOCK_SIZE];
  for (idx_t pos = 0; pos < buffer_size; pos += CRYPTO_BLOCK_SIZE) {
    const auto next = std::min<idx_t>(buffer_size - pos, CRYPTO_BLOCK_SIZE);
    aes.Process(buffer + pos, next, aes_buffer);
    out.WriteData(aes_buffer, next);
  }

  data_t tag[TAG_BYTES];
  aes.Finalize(tag);
  out.WriteData(tag, TAG_BYTES);

  return LENGTH_BYTES + total_length;
}

std::string ParquetCrypto::UniqueFileIdentifier(
  const duckdb_parquet::EncryptionAlgorithm& encryption_algorithm) {
  if (encryption_algorithm.__isset.AES_GCM_V1) {
    const auto& algorithm = encryption_algorithm.AES_GCM_V1;
    return absl::StrCat(algorithm.aad_prefix, algorithm.aad_file_unique);
  }
  if (encryption_algorithm.__isset.AES_GCM_CTR_V1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("File is encrypted with AES_GCM_CTR_V1, which is not supported"));
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG("File is encrypted but no encryption algorithm is set"));
}

int8_t ParquetCrypto::GetModuleHeader(const ColumnChunk& chunk,
                                      uint16_t page_ordinal) {
  if (page_ordinal > 0) {
    // always return data page header if ordinal > 0
    return DATA_PAGE_HEADER;
  }
  // There is at maximum 1 dictionary or index page header per column chunk
  if (chunk.meta_data.__isset.dictionary_page_offset) {
    return DICTIONARY_PAGE_HEADER;
  } else if (chunk.meta_data.__isset.index_page_offset) {
    return OFFSET_INDEX;
  }

  return DATA_PAGE_HEADER;
}

int8_t ParquetCrypto::GetModule(const ColumnChunk& chunk,
                                PageType::type page_type) {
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Module not found"));
  }
}

static int16_t DataPageOrdinal(uint16_t page_ordinal) {
  constexpr auto kMax = std::numeric_limits<int16_t>::max();
  if (page_ordinal > kMax) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("An encrypted column chunk has more than ",
                            kMax + 1, " data pages"));
  }
  return static_cast<int16_t>(page_ordinal);
}

int16_t ParquetCrypto::GetFinalPageOrdinal(const ColumnChunk& chunk,
                                           uint8_t module,
                                           uint16_t page_ordinal) {
  switch (module) {
    case DATA_PAGE_HEADER:
      if (chunk.meta_data.__isset.dictionary_page_offset) {
        page_ordinal -= 1;
      } else if (chunk.meta_data.__isset.index_page_offset) {
        page_ordinal -= 1;
      }
      return DataPageOrdinal(page_ordinal);
    case DATA_PAGE:
      return DataPageOrdinal(page_ordinal);
    default:
      // All modules except DataPage(Header) are -1 (absent)
      return -1;
  }
}

void ParquetCrypto::GenerateAdditionalAuthenticatedData(
  Allocator& allocator, CryptoMetaData& aad_crypto_metadata) {
  if (aad_crypto_metadata.IsEmpty()) {
    // no aad, old duckdb-parquet crypto implementation
    aad_crypto_metadata.ClearAdditionalAuthenticatedData();
    return;
  }
  aad_crypto_metadata.additional_authenticated_data->WriteParquetAAD(
    aad_crypto_metadata);
}

bool ParquetCrypto::ValidKey(const std::string& key) {
  switch (key.size()) {
    case 16:
    case 24:
    case 32:
      return true;
    default:
      return false;
  }
}

static std::string Base64Decode(const std::string& key) {
  return Blob::FromBase64(key);
}

void ParquetCrypto::AddKey(ClientContext& context,
                           const FunctionParameters& parameters) {
  if (parameters.values[0].IsNull() || parameters.values[1].IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("add_parquet_key: key name and key cannot be NULL"));
  }
  const auto& key_name = StringValue::Get(parameters.values[0]);
  const auto& key = StringValue::Get(parameters.values[1]);

  auto keys = ParquetKeys::Get(context);
  if (ValidKey(key)) {
    keys->AddKey(key_name, key);
  } else {
    std::string decoded_key;
    try {
      decoded_key = Base64Decode(key);
    } catch (const irs::DataException&) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "Invalid AES key. Not a plain AES key NOR a base64 encoded string"));
    }
    if (!ValidKey(decoded_key)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid AES key. Must have a length of 128, "
                              "192, or 256 bits (16, 24, or 32 bytes)"));
    }
    keys->AddKey(key_name, decoded_key);
  }
}

CryptoMetaData::CryptoMetaData(Allocator& allocator) {
  additional_authenticated_data =
    std::make_unique<ParquetAdditionalAuthenticatedData>(allocator);
}

void CryptoMetaData::Initialize(std::string_view unique_file_identifier_p,
                                int16_t row_group_ordinal_p,
                                int16_t column_ordinal_p, int8_t module_p,
                                int16_t page_ordinal_p) {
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

void CryptoMetaData::SetModule(int8_t module_p) { module = module_p; }

void CryptoMetaData::ClearAdditionalAuthenticatedData() {
  additional_authenticated_data = nullptr;
}

bool CryptoMetaData::IsEmpty() const { return unique_file_identifier.empty(); }

}  // namespace duckdb
