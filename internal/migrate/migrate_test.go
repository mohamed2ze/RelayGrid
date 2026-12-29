package migrate

import (
	"testing"
	"testing/fstest"
)

func TestLoadMigrationFiles_SortsUpFilesAndComputesChecksums(t *testing.T) {
	fsys := fstest.MapFS{
		"0002_second.up.sql":  {Data: []byte("SELECT 2;")},
		"0001_first.up.sql":   {Data: []byte("SELECT 1;")},
		"0001_first.down.sql": {Data: []byte("DROP TABLE x;")},
		"README.md":           {Data: []byte("ignored")},
	}
	files, err := loadMigrationFiles(fsys)
	if err != nil {
		t.Fatalf("loadMigrationFiles failed: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 up migrations, got %d", len(files))
	}
	if files[0].version != "0001_first" || files[1].version != "0002_second" {
		t.Fatalf("unexpected sort order: %+v", files)
	}
	if len(files[0].checksum) != 64 {
		t.Fatalf("expected sha256 hex checksum, got %q", files[0].checksum)
	}
	other, err := loadMigrationFiles(fstest.MapFS{
		"0001_first.up.sql": {Data: []byte("SELECT 1; -- edited")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if other[0].checksum == files[0].checksum {
		t.Fatal("expected content edit to change checksum")
	}
}
