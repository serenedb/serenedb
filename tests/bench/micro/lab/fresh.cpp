// The designer's table (design A) in the lab
#include "fresh.hpp"

LAB_TABLE(fresh, [](const lab::Setup& s) -> std::unique_ptr<lab::GroupBy> { return fresh::Make(s, false); })
LAB_TABLE(fresh_calls, [](const lab::Setup& s) -> std::unique_ptr<lab::GroupBy> { return fresh::Make(s, true); })
