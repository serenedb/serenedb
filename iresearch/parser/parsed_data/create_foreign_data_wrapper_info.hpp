#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct CreateForeignDataWrapperInfo : public CreateInfo {
	CreateForeignDataWrapperInfo();

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
};

} // namespace duckdb
