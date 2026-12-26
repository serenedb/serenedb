////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/avro/avro_copy.hpp"
#include "iresearch/avro/avro_metadata.hpp"
#include "iresearch/avro/read_avro.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {

void RegisterAvro(BuiltinFunctions& loader) {
  loader.AddFunction(ReadAvro::GetFunctionSet());
  TableFunctionSet single_file_set("read_single_avro_file");
  single_file_set.AddFunction(ReadAvro::GetSingleFileFunction());
  loader.AddFunction(std::move(single_file_set));
  loader.AddFunction(AvroMetadata::GetFunction());
  loader.AddFunction(AvroCopyFunction::Create());
}

}  // namespace duckdb
