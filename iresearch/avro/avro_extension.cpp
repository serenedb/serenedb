#include "iresearch/duckdb.hpp"

#include "iresearch/avro/avro_copy.hpp"
#include "iresearch/avro/avro_metadata.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/avro/read_avro.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {

void RegisterAvro(BuiltinFunctions &loader) {
	loader.AddFunction(ReadAvro::GetFunctionSet());
	TableFunctionSet single_file_set("read_single_avro_file");
	single_file_set.AddFunction(ReadAvro::GetSingleFileFunction());
	loader.AddFunction(std::move(single_file_set));
	loader.AddFunction(AvroMetadata::GetFunction());
	loader.AddFunction(AvroCopyFunction::Create());
	DBConfig::GetConfig(loader.GetDatabaseInstance()).replacement_scans.emplace_back(ReadAvro::Replacement);
}

} // namespace duckdb
