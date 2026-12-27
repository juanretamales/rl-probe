package vertica

import (
	"testing"
)

func TestVerticaDSN(t *testing.T) {
	c := NewConnector(Config{
		TargetID: "vertica-test",
		Host:     "127.0.0.1",
		Port:     5433,
		Database: "VMart",
		User:     "dbadmin",
		Password: "secret",
	})
	got := c.dsn()
	want := "vertica://dbadmin:secret@127.0.0.1:5433/VMart"
	if got != want {
		t.Fatalf("dsn mismatch: got %q, want %q", got, want)
	}
}
