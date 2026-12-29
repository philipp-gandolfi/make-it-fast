package main

import "testing"

func TestSelectProfileClients(t *testing.T) {
	for _, name := range []string{"verify", "quick", "full"} {
		t.Run(name, func(t *testing.T) {
			original := profiles[name]
			want := original
			want.Clients = 8
			got, err := selectProfile(name, 8)
			if err != nil || got != want {
				t.Fatalf("override: got %+v, %v, want %+v", got, err, want)
			}
			got, err = selectProfile(name, 0)
			if err != nil || got != original {
				t.Errorf("default after override: got %+v, %v, want %+v", got, err, original)
			}
		})
	}
	if _, err := selectProfile("quick", -1); err == nil {
		t.Error("negative client count accepted")
	}
	if _, err := selectProfile("unknown", 8); err == nil {
		t.Error("unknown profile accepted")
	}
}
