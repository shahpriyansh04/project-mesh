// Package e2e tests a running cluster against the requirements F1 to F16 and
// the guarantee and hook tables of docs/PRD.md. The tests need real node
// processes, so they are behind a build tag:
//
//	go test -tags e2e -timeout 30m ./test/e2e
//
// The tests of agent tasks can run in four groups with -run:
//
//	TestF13(Tasks|TaskWaits|RuleTimeout|UnknownOutcome|CheckHook)
//	TestF13(Takeover|AgentDies|NodeDies|MajorityLost|TasksSurvive)
//	TestF14
//	TestF1[56]
//
// E2E_SLOW=1 adds the tests that wait for the 10 minute life of a join token.
package e2e
