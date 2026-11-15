package main

import (
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
)

const defaultListenAddr = "127.0.0.1:19105"

type snapshot struct {
	PrimaryUp bool
	Torrents  []torrentRow
	Clients   []clientRow
	Disks     []diskRow
	Load1     *float64
	Load5     *float64
	Load15    *float64
	Jobs      []jobRow
}

type torrentRow struct {
	State    string
	UpRate   int64
	DownRate int64
}

type clientRow struct {
	Kind    string
	Enabled bool
}

type diskRow struct {
	Root  string
	Free  uint64
	Total uint64
}

type jobRow struct {
	Status string
	Kind   string
}

func normalizeListenAddr(addr string) (string, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		addr = defaultListenAddr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("listenAddr must be host:port")
	}
	if strings.TrimSpace(port) == "" {
		return "", fmt.Errorf("listenAddr port required")
	}
	ip := net.ParseIP(strings.TrimSpace(host))
	if ip == nil || !ip.IsLoopback() {
		return "", fmt.Errorf("listenAddr must bind loopback only")
	}
	return net.JoinHostPort(ip.String(), port), nil
}

func scrapeURL(listenAddr string) string {
	addr, err := normalizeListenAddr(listenAddr)
	if err != nil {
		addr = defaultListenAddr
	}
	return "http://" + addr + "/metrics"
}

func renderOpenMetrics(snap snapshot) string {
	var b strings.Builder
	writeHelpType(&b, "fleet_torrents", "gauge", "Torrent count by state (primary engine).")
	byState := map[string]int{}
	var upSum, downSum int64
	for _, t := range snap.Torrents {
		state := strings.TrimSpace(t.State)
		if state == "" {
			state = "unknown"
		}
		byState[state]++
		upSum += t.UpRate
		downSum += t.DownRate
	}
	for _, state := range sortedKeys(byState) {
		fmt.Fprintf(&b, "fleet_torrents{state=%q} %d\n", state, byState[state])
	}

	writeHelpType(&b, "fleet_torrent_up_bytes_per_second", "gauge", "Sum of torrent upload rates (bytes/s).")
	fmt.Fprintf(&b, "fleet_torrent_up_bytes_per_second %d\n", upSum)
	writeHelpType(&b, "fleet_torrent_down_bytes_per_second", "gauge", "Sum of torrent download rates (bytes/s).")
	fmt.Fprintf(&b, "fleet_torrent_down_bytes_per_second %d\n", downSum)

	writeHelpType(&b, "fleet_clients", "gauge", "Configured clients by kind and enabled flag.")
	clientCounts := map[string]int{}
	for _, c := range snap.Clients {
		kind := strings.TrimSpace(c.Kind)
		if kind == "" {
			kind = "unknown"
		}
		key := kind + "|" + strconv.FormatBool(c.Enabled)
		clientCounts[key]++
	}
	for _, key := range sortedKeys(clientCounts) {
		parts := strings.SplitN(key, "|", 2)
		fmt.Fprintf(&b, "fleet_clients{kind=%q,enabled=%q} %d\n", parts[0], parts[1], clientCounts[key])
	}

	writeHelpType(&b, "fleet_client_primary_up", "gauge", "1 if primary torrent list succeeded.")
	primary := 0
	if snap.PrimaryUp {
		primary = 1
	}
	fmt.Fprintf(&b, "fleet_client_primary_up %d\n", primary)

	writeHelpType(&b, "fleet_disk_bytes_free", "gauge", "Free bytes for download roots.")
	writeHelpType(&b, "fleet_disk_bytes_total", "gauge", "Total bytes for download roots.")
	for _, d := range snap.Disks {
		root := strings.TrimSpace(d.Root)
		if root == "" {
			continue
		}
		fmt.Fprintf(&b, "fleet_disk_bytes_free{root=%q} %d\n", root, d.Free)
		fmt.Fprintf(&b, "fleet_disk_bytes_total{root=%q} %d\n", root, d.Total)
	}

	writeHelpType(&b, "fleet_loadavg", "gauge", "Host load average.")
	if snap.Load1 != nil {
		fmt.Fprintf(&b, "fleet_loadavg{period=%q} %g\n", "1m", *snap.Load1)
	}
	if snap.Load5 != nil {
		fmt.Fprintf(&b, "fleet_loadavg{period=%q} %g\n", "5m", *snap.Load5)
	}
	if snap.Load15 != nil {
		fmt.Fprintf(&b, "fleet_loadavg{period=%q} %g\n", "15m", *snap.Load15)
	}

	writeHelpType(&b, "fleet_jobs", "gauge", "Recent jobs by status and kind.")
	jobCounts := map[string]int{}
	for _, j := range snap.Jobs {
		status := strings.TrimSpace(j.Status)
		if status == "" {
			status = "unknown"
		}
		kind := strings.TrimSpace(j.Kind)
		if kind == "" {
			kind = "unknown"
		}
		jobCounts[status+"|"+kind]++
	}
	for _, key := range sortedKeys(jobCounts) {
		parts := strings.SplitN(key, "|", 2)
		fmt.Fprintf(&b, "fleet_jobs{status=%q,kind=%q} %d\n", parts[0], parts[1], jobCounts[key])
	}
	return b.String()
}

func writeHelpType(b *strings.Builder, name, typ, help string) {
	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s %s\n", name, typ)
}

func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
