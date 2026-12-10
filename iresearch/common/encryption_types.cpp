#include "iresearch/common/encryption_types.hpp"
#include "iresearch/storage/storage_info.hpp"

namespace duckdb {

static constexpr EncryptionTypes::EncryptionVersion MAX_VERSION = EncryptionTypes::V0_1;

string EncryptionTypes::CipherToString(CipherType cipher_p) {
	switch (cipher_p) {
	case GCM:
		return "GCM";
	case CTR:
		return "CTR";
	case CBC:
		return "CBC";
	default:
		return "INVALID";
	}
}

using CipherType = EncryptionTypes::CipherType;
using Version = EncryptionTypes::EncryptionVersion;

EncryptionTag::EncryptionTag() : tag(new data_t[MainHeader::AES_TAG_LEN]()) {
	tag_len = MainHeader::AES_TAG_LEN;
}

EncryptionCanary::EncryptionCanary() : canary(new data_t[MainHeader::CANARY_BYTE_SIZE]()) {
#ifdef DEBUG
	// Check whether canary is zero-initialized
	for (idx_t i = 0; i < MainHeader::CANARY_BYTE_SIZE; i++) {
		if (canary[i] != 0) {
			throw InvalidInputException("Nonce is not correctly zero-initialized!");
		}
	}
#endif
}

EncryptionNonce::EncryptionNonce(CipherType cipher_p, Version version_p) : version(version_p), cipher(cipher_p) {
	switch (version) {
	case Version::V0_0:
		// for prior versions
		// nonce len is 16 for both GCM and CTR
		nonce_len = MainHeader::AES_NONCE_LEN_DEPRECATED;
		nonce = unique_ptr<data_t[]>(new data_t[nonce_len]());
		break;
	case Version::V0_1:
		if (cipher == CipherType::CTR) {
			// for CTR we need a 16-byte nonce / iv
			// the last 4 bytes (counter) are zeroed-out
			nonce_len = MainHeader::AES_IV_LEN;
			nonce = unique_ptr<data_t[]>(new data_t[nonce_len]());
			break;
		}
		// we fall through to NONE (often Parquet) with a 12-byte nonce
		DUCKDB_EXPLICIT_FALLTHROUGH;
	case Version::NONE:
		nonce_len = MainHeader::AES_NONCE_LEN;
		nonce = unique_ptr<data_t[]>(new data_t[nonce_len]());
		break;
	default:
		throw InvalidConfigurationException("Encryption version not recognized!");
	}

#ifdef DEBUG
	// Check whether the nonce is zero-initialized
	for (idx_t i = 0; i < nonce_len; i++) {
		if (nonce[i] != 0) {
			throw InvalidInputException("Nonce is not correctly zero-initialized!");
		}
	}
#endif
}

data_ptr_t EncryptionNonce::data() {
	return nonce.get();
}

idx_t EncryptionNonce::size() const {
	// always return 12 bytes
	if (version == Version::V0_0) {
		// in the first version, nonce was always 16
		return MainHeader::AES_NONCE_LEN_DEPRECATED;
	}
	// in v1, nonce is always 12
	return MainHeader::AES_NONCE_LEN;
}

idx_t EncryptionNonce::total_size() const {
	return nonce_len;
}

} // namespace duckdb
