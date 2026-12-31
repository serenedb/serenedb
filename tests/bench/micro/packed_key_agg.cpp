#pragma clang diagnostic ignored "-Weverything"
#include "lab/lab.cpp"
#include "lab/engine.cpp"
#include "lab/plain.cpp"
#include "lab/fresh.cpp"

#include "bench_module.hpp"

namespace {
int LabMain(int argc, char** argv) { sdb::bench::InitEngine(); const int rc = lab::Main(argc, argv); sdb::bench::StopEngine(); return rc; }
[[maybe_unused]] const bool kMain = sdb::bench::AddMain(SDB_BENCH_MODULE, &LabMain);
}  // namespace
