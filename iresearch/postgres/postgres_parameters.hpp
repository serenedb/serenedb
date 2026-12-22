//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_parameters.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/common/message_buffer.hpp"
#include "iresearch/pg/serialize.hpp"
#include "iresearch/postgres/postgres_utils.hpp"
#include "iresearch/postgres/postgres_version.hpp"

namespace duckdb {

std::string WritePostgresConstant(const Value &value);

class PostgresParameters {
public:
	PostgresParameters() = default;
	PostgresParameters(ClientContext &context, std::vector<Oid> types, std::vector<Value> values);

	bool Empty() const {
		return !encoded;
	}

	irs::pg::Parameters Bind() const {
		if (!encoded) {
			return {};
		}
		return {.types = encoded->types, .values = encoded->values, .formats = encoded->formats};
	}

private:
	friend class PostgresKeyArrays;

	struct Encoded {
		std::vector<Oid> types;
		std::vector<std::string_view> values;
		std::vector<int16_t> formats;
		std::string bytes;
	};

	explicit PostgresParameters(std::shared_ptr<const Encoded> encoded_p) : encoded(std::move(encoded_p)) {
	}

	std::shared_ptr<const Encoded> encoded;
};

class PostgresKeyArrays {
public:
	PostgresKeyArrays(ClientContext &context, const std::vector<LogicalType> &types, const std::vector<Oid> &elements);

	Oid Element(idx_t column) const {
		return columns[column].element;
	}

	PostgresParameters Encode(const DataChunk &keys);

private:
	struct Column {
		LogicalType type;
		Oid element;
		std::unique_ptr<irs::pg::ChunkSerializer> serializer;
	};

	irs::pg::SerializationContext serialization;
	std::vector<Column> columns;
	DataChunk column_keys;
	message::Buffer out;
};

} // namespace duckdb
