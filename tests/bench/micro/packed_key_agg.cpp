#pragma clang diagnostic ignored "-Weverything"
#pragma clang diagnostic error "-Wreturn-type"
#include "lab/merge_lab.cpp"

#include "bench_module.hpp"

namespace {
[[maybe_unused]] const bool kMain = sdb::bench::AddMain(SDB_BENCH_MODULE, &MergeLabMain);
}  // namespace
