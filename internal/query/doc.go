// Package query executes Chronicle Query Language statements against the
// storage engine.
//
// A Planner compiles a parsed CQL query and time window into a Plan, pushing
// safe conjunctive predicates into storage so block time-range pruning and
// inverted indexes can narrow candidate rows. The executor then evaluates the
// full filter AST against logs or spans, applies pipeline aggregations, and
// returns matched records or grouped aggregate rows together with scan stats.
package query
