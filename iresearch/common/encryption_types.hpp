//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/encryption_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/string_util.hpp"

namespace duckdb {

class EncryptionTypes {
public:
	enum CipherType : uint8_t { INVALID = 0, GCM = 1, CTR = 2, CBC = 3 };
	enum Mode { ENCRYPT, DECRYPT };
	enum EncryptionVersion : uint8_t { V0_0 = 0, V0_1 = 1, NONE = 127 };

	static std::string CipherToString(CipherType cipher_p);
};

struct EncryptionNonce {
	explicit EncryptionNonce(EncryptionTypes::CipherType cipher = EncryptionTypes::GCM,
	                         EncryptionTypes::EncryptionVersion version = EncryptionTypes::EncryptionVersion::V0_1);
	data_ptr_t data();
	idx_t size() const;
	idx_t total_size() const;

private:
	std::unique_ptr<data_t[]> nonce;
	idx_t nonce_len;

private:
	EncryptionTypes::EncryptionVersion version;
	EncryptionTypes::CipherType cipher;
};

} // namespace duckdb
