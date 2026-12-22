#pragma once

#include <string>

#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include <memory>

namespace duckdb {

struct ShreddingType;
class ClientContext;
class Deserializer;
class Serializer;

struct ChildShreddingTypes {
public:
	ChildShreddingTypes();

public:
	ChildShreddingTypes Copy() const;

public:
	void Serialize(Serializer &serializer) const;
	static ChildShreddingTypes Deserialize(Deserializer &source);

public:
	std::unique_ptr<irs::containers::NodeHashMap<std::string, ShreddingType>> types;
};

struct ShreddingType {
public:
	ShreddingType();
	explicit ShreddingType(const LogicalType &type);

public:
	bool operator==(const ShreddingType &other) const;

public:
	ShreddingType Copy() const;

public:
	void Serialize(Serializer &serializer) const;
	static ShreddingType Deserialize(Deserializer &source);

public:
	static ShreddingType GetShreddingTypes(const Value &val, ClientContext &context);
	void AddChild(const Identifier &name, ShreddingType &&child);
	optional_ptr<const ShreddingType> GetChild(const Identifier &name) const;

public:
	bool set = false;
	LogicalType type;
	ChildShreddingTypes children;
};

} // namespace duckdb
