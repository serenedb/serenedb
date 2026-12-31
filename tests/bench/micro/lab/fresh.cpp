// The designer's table in the lab. fresh: count and sums known to the table; fresh_calls: every aggregate through its functions
#include "fresh.hpp"

LAB_TABLE(fresh, [](const lab::Setup& s) -> std::unique_ptr<lab::GroupBy> { return fresh::Make(s, {}); })
LAB_TABLE(fresh_calls, [](const lab::Setup& s) -> std::unique_ptr<lab::GroupBy> { return fresh::Make(s, {.functions = true}); })
