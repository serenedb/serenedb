//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/alter_scalar_function_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/parser/parsed_data/alter_info.hpp"

namespace duckdb {
struct CreateScalarFunctionInfo;

//===--------------------------------------------------------------------===//
// Alter Scalar Function
//===--------------------------------------------------------------------===//
enum class AlterScalarFunctionType : uint8_t {
	INVALID = 0,
	ADD_FUNCTION_OVERLOADS = 1,
	RENAME_SCALAR_FUNCTION = 200,
	SET_FUNCTION_ATTRIBUTES = 201
};

struct AlterScalarFunctionInfo : public AlterInfo, public RoutineReference {
	AlterScalarFunctionInfo(AlterScalarFunctionType type, const AlterEntryData &data);
	~AlterScalarFunctionInfo() override;

	AlterScalarFunctionType alter_scalar_function_type;

public:
	CatalogType GetCatalogType() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

protected:
	explicit AlterScalarFunctionInfo(AlterScalarFunctionType type);
};

//===--------------------------------------------------------------------===//
// RenameScalarFunctionInfo
//===--------------------------------------------------------------------===//
// Used for ALTER FUNCTION ... RENAME TO ... Note: in SereneDB user-defined
// functions may be stored as either scalar or table macros; the binder/catalog
// skip the usual entry-type lookup for this info so the schema handler can
// resolve either kind by name.
struct RenameScalarFunctionInfo : public RenameEntryInfo<RenameScalarFunctionInfo, AlterScalarFunctionInfo,
                                                         AlterScalarFunctionType::RENAME_SCALAR_FUNCTION> {
	using RenameEntryInfo::RenameEntryInfo;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterScalarFunctionInfo> Deserialize(Deserializer &deserializer);

private:
	RenameScalarFunctionInfo() = default;
};

struct AlterFunctionAttributesInfo : public AlterScalarFunctionInfo {
	explicit AlterFunctionAttributesInfo(const AlterEntryData &data);

	bool set_security = false;
	bool security_definer = false;
	bool set_stability = false;
	FunctionStability stability = FunctionStability::VOLATILE;
	bool set_strict = false;
	bool strict = false;
	bool replace_config = false;
	std::vector<std::string> config;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterScalarFunctionInfo> Deserialize(Deserializer &deserializer);

private:
	AlterFunctionAttributesInfo();
};

//===--------------------------------------------------------------------===//
// AddScalarFunctionOverloadInfo
//===--------------------------------------------------------------------===//
struct AddScalarFunctionOverloadInfo : public AlterScalarFunctionInfo {
	AddScalarFunctionOverloadInfo(const AlterEntryData &data, std::unique_ptr<CreateScalarFunctionInfo> new_overloads);
	~AddScalarFunctionOverloadInfo() override;

	std::unique_ptr<CreateScalarFunctionInfo> new_overloads;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
