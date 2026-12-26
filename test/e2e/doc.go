// Package e2e tests a running cluster against the requirements F1 to F12 and
// the guarantee and hook tables of docs/PRD.md. The tests need real node
// processes, so they are behind a build tag:
//
//	go test -tags e2e -timeout 30m ./test/e2e
//
// E2E_SLOW=1 adds the tests that wait for the 10 minute life of a join token.
package e2e
