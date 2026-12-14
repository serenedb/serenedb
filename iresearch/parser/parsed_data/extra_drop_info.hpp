//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/drop_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/secret/secret.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

enum class ExtraDropInfoType : uint8_t {
	INVALID = 0,

	SECRET_INFO = 1,
	TRIGGER_INFO = 2,
	DISCARD_INFO = 3
};

enum class DiscardTarget : uint8_t { ALL = 0, PLANS = 1, SEQUENCES = 2, TEMP = 3 };

struct ExtraDropInfo {
	explicit ExtraDropInfo(ExtraDropInfoType info_type) : info_type(info_type) {
	}
	virtual ~ExtraDropInfo() {
	}

	ExtraDropInfoType info_type;

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
	virtual std::unique_ptr<ExtraDropInfo> Copy() const = 0;

	virtual void Serialize(Serializer &serializer) const;
	static std::unique_ptr<ExtraDropInfo> Deserialize(Deserializer &deserializer);
};

struct ExtraDropTriggerInfo : public ExtraDropInfo {
	ExtraDropTriggerInfo();
	ExtraDropTriggerInfo(const ExtraDropTriggerInfo &info);

	//! Table the trigger is on
	std::unique_ptr<TableRef> base_table;

public:
	std::unique_ptr<ExtraDropInfo> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ExtraDropInfo> Deserialize(Deserializer &deserializer);
};

struct ExtraDropSecretInfo : public ExtraDropInfo {
	ExtraDropSecretInfo();
	ExtraDropSecretInfo(const ExtraDropSecretInfo &info);

	//! Secret Persistence
	SecretPersistType persist_mode = SecretPersistType::DEFAULT;
	//! (optional) the name of the storage to drop from
	std::string secret_storage;

public:
	std::unique_ptr<ExtraDropInfo> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ExtraDropInfo> Deserialize(Deserializer &deserializer);
};

struct ExtraDropDiscardInfo : public ExtraDropInfo {
	ExtraDropDiscardInfo();
	explicit ExtraDropDiscardInfo(DiscardTarget target);

	DiscardTarget target = DiscardTarget::ALL;

public:
	std::unique_ptr<ExtraDropInfo> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ExtraDropInfo> Deserialize(Deserializer &deserializer);
};

} // namespace duckdb
