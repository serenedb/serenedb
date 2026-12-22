//===----------------------------------------------------------------------===//
//
//                         DuckDB
//
// dsdgen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/types/data_chunk.hpp"

#include <cstdint>
#include <optional>

namespace duckdb {
class ClientContext;
}

namespace tpcds {

struct DSDGenWrapper {
	//! Create the TPC-DS tables in the given schema with the given suffix; a partial generation keeps tables that exist
	static void CreateTPCDSSchema(duckdb::ClientContext &context, const duckdb::Identifier &catalog,
	                              const std::vector<duckdb::Identifier> &schema, std::string suffix, bool keys,
	                              bool overwrite, bool partial);
	//! Throws when children and step do not describe a part of the data
	static void ValidateSteps(uint32_t children, std::optional<uint32_t> step);

	static uint32_t QueriesCount();
	//! Gets the specified TPC-DS Query number as a string
	static std::string GetQuery(int query);
	//! Gets the specified TPC-DS Query number with the substitution parameters for the given scale factor
	static std::string GetQuery(int query, double sf);
	//! Returns the CSV answer of a TPC-DS query
	static std::string GetAnswer(double sf, int query);
};

class DSDGenGenerator {
public:
	virtual ~DSDGenGenerator();

	//! Generate the next batch of data, returning true when generation is complete
	virtual bool GenerateNext() = 0;
	//! Returns the progress percentage in [0, 100]
	virtual double Progress() const = 0;
	//! Returns whether generation can safely be resumed by a different async task
	virtual bool CanYield() const = 0;
};

//! Generates the data of a scale factor, or with step only the step-th of children parts of every table
std::unique_ptr<DSDGenGenerator> CreateDSDGenGenerator(duckdb::ClientContext &context, double sf,
                                                       const duckdb::Identifier &catalog,
                                                       const std::vector<duckdb::Identifier> &schema,
                                                       std::string suffix,
                                                       uint32_t children, std::optional<uint32_t> step);

} // namespace tpcds
