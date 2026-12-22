package db

import "testing"

func TestCheckDroppable(t *testing.T) {
	for _, s := range []string{"jq_chaos", "_x", "a1"} {
		if err := checkDroppable(s); err != nil {
			t.Errorf("%q: %v", s, err)
		}
	}
	for _, s := range []string{"", "public", "pg_catalog", "information_schema", "Upper", "a b", `x"; drop`, "1a"} {
		if checkDroppable(s) == nil {
			t.Errorf("%q should be refused", s)
		}
	}
}
