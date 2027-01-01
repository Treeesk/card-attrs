package main

import "testing"

func TestDiskConfig(t *testing.T) {
	for _, key := range []string{"PARTITIONS", "SNAPSHOT_KEEP", "SNAPSHOT_DIR"} {
		t.Setenv(key, "")
	}
	cfg, err := diskConfig()
	if err != nil || cfg.Dir != "/data/snapshots" || cfg.Partitions != 16 || cfg.Keep != 3 {
		t.Fatalf("defaults: %+v, %v", cfg, err)
	}
	t.Setenv("SNAPSHOT_DIR", "/snapshots")
	t.Setenv("PARTITIONS", "8")
	t.Setenv("SNAPSHOT_KEEP", "2")
	cfg, err = diskConfig()
	if err != nil || cfg.Dir != "/snapshots" || cfg.Partitions != 8 || cfg.Keep != 2 {
		t.Fatalf("variant 2: %+v, %v", cfg, err)
	}
	for _, key := range []string{"PARTITIONS", "SNAPSHOT_KEEP"} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, "0")
			if _, err := diskConfig(); err == nil {
				t.Fatalf("accepted %s=0", key)
			}
		})
	}
}
