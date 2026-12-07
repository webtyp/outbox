package tests

import (
	"testing"

	"webtyp.com/ddl"
	"webtyp.com/model"

	"webtyp.com/outbox"
	"webtyp.com/outbox/migrate"
)

// migrationModels are this repo's tables in foreign-key order: the order Migrate creates them in.
func migrationModels() []model.Model {
	return []model.Model{&outbox.Mutation{}}
}

// Migrate creates this repo's tables in foreign-key order. Adding columns or stopping on an error is ddl.Sync's
// job, tested in ddl.
func TestMigrate_CreatesTablesInForeignKeyOrder(t *testing.T) {
	tables, err := ddl.Capture([]ddl.Step{{Name: "migrate", Run: migrate.Migrate}})
	if err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	want := migrationModels()
	if len(tables) != len(want) {
		t.Fatalf("got %d tables, want %d: %+v", len(tables), len(want), tables)
	}
	for i, m := range want {
		if got := tables[i].Model.ModelName(); got != m.ModelName() {
			t.Errorf("table %d: got %s, want %s (foreign-key order)", i, got, m.ModelName())
		}
	}
}
