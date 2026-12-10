#include "iresearch/tpcds/dsdgen/dsdgen_helpers.hpp"

#define DECLARER
#include "iresearch/tpcds/dsdgen/dsdgen-c/address.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/build_support.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/config.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/dist.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/genrand.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/params.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/parallel.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/porting.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/scaling.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/tdefs.h"
#include "iresearch/tpcds/dsdgen/dsdgen-c/init.h"

namespace tpcds {

void InitializeDSDgen(double scale, int parallel, int child) {
	InitConstants::Reset();
	ResetCountCount();
	std::string t = std::to_string(scale);
	set_str("SCALE", (char *)t.c_str()); // set SF, which also does a default init (e.g. random seed)
	if (parallel > 1) {
		auto parallel_value = std::to_string(parallel);
		auto child_value = std::to_string(child);
		set_int("PARALLEL", parallel_value.c_str());
		set_int("CHILD", child_value.c_str());
	}
	init_rand();                         // no random numbers without this
}

ds_key_t GetRowCount(int table_id) {
	return get_rowcount(table_id);
}

void ResetCountCount() {
	resetCountCount();
}

void SkipTableRows(int table_id, ds_key_t count) {
	row_skip(table_id, count);
}

tpcds_table_def GetTDefByNumber(int table_id) {
	auto tdef = getSimpleTdefsByNumber(table_id);
	tpcds_table_def def;
	def.name = tdef->name;
	def.fl_child = tdef->flags & FL_CHILD ? 1 : 0;
	def.fl_small = tdef->flags & FL_SMALL ? 1 : 0;
	def.fl_type_2 = tdef->flags & FL_TYPE_2 ? 1 : 0;
	def.first_column = tdef->nFirstColumn;
	def.null_bitmap = &tdef->kNullBitMap;
	return def;
}

tpcds_builder_func GetTDefFunctionByNumber(int table_id) {
	auto table_funcs = getTdefFunctionsByNumber(table_id);
	return table_funcs->builder;
}

} // namespace tpcds
