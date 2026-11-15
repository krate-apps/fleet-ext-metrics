package main

import (
	"strings"
	"testing"
)

func TestNormalizeListenAddr_loopbackOnly(t *testing.T) {
	got, err := normalizeListenAddr("127.0.0.1:19105")
	if err != nil || got != "127.0.0.1:19105" {
		t.Fatalf("got %q err=%v", got, err)
	}
	if _, err := normalizeListenAddr("0.0.0.0:19105"); err == nil {
		t.Fatal("expected non-loopback rejection")
	}
	if _, err := normalizeListenAddr("192.168.1.1:19105"); err == nil {
		t.Fatal("expected non-loopback rejection")
	}
	got, err = normalizeListenAddr("")
	if err != nil || got != defaultListenAddr {
		t.Fatalf("default got %q err=%v", got, err)
	}
}

func TestRenderOpenMetrics_lowCardinality(t *testing.T) {
	l1, l5, l15 := 0.1, 0.2, 0.3
	text := renderOpenMetrics(snapshot{
		PrimaryUp: true,
		Torrents: []torrentRow{
			{State: "seeding", UpRate: 100, DownRate: 0},
			{State: "seeding", UpRate: 50, DownRate: 0},
			{State: "downloading", UpRate: 0, DownRate: 200},
		},
		Clients: []clientRow{
			{Kind: "rtorrent", Enabled: true},
			{Kind: "qbittorrent", Enabled: false},
		},
		Disks: []diskRow{{Root: "/data", Free: 10, Total: 100}},
		Load1: &l1, Load5: &l5, Load15: &l15,
		Jobs: []jobRow{
			{Status: "running", Kind: "rclone.copy"},
			{Status: "succeeded", Kind: "rclone.copy"},
		},
	})
	mustContain := []string{
		`fleet_torrents{state="seeding"} 2`,
		`fleet_torrents{state="downloading"} 1`,
		`fleet_torrent_up_bytes_per_second 150`,
		`fleet_torrent_down_bytes_per_second 200`,
		`fleet_clients{kind="rtorrent",enabled="true"} 1`,
		`fleet_client_primary_up 1`,
		`fleet_disk_bytes_free{root="/data"} 10`,
		`fleet_loadavg{period="1m"} 0.1`,
		`fleet_jobs{status="running",kind="rclone.copy"} 1`,
	}
	for _, want := range mustContain {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in:\n%s", want, text)
		}
	}
	forbidden := []string{"hash=", "name=", "url=", "ABCDEF"}
	for _, bad := range forbidden {
		if strings.Contains(text, bad) {
			t.Fatalf("high-cardinality leak %q in:\n%s", bad, text)
		}
	}
}

func TestScrapeURL(t *testing.T) {
	if got := scrapeURL("127.0.0.1:19105"); got != "http://127.0.0.1:19105/metrics" {
		t.Fatalf("got %q", got)
	}
}
