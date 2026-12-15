// Command chronicle is the metrics observer: it pulls the network's metrics
// tree from one known node, decrypts snapshots, and exposes/exports them.
//
//	watch             pull every 3 minutes and serve Prometheus metrics
//	collect           pull once into an empty database, write sporeprint.csv (+ gaps.txt) and metrics.csv, exit (sporebiome runs it)
//	export-sporeprint write sporeprint.csv (+ gaps.txt) and metrics.csv from an existing database
//
// sporeprint.csv is the event feed time_utc,event,node_id,peer_id,detail;
// gaps.txt next to it lists holes in node journals and exists only when
// there are any.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"sporemachine/internal/chronicle"
	"sporemachine/internal/storage"
)

const pullInterval = 3 * time.Minute

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "watch":
		watchCmd(os.Args[2:])
	case "collect":
		collectCmd(os.Args[2:])
	case "export-sporeprint":
		exportSporeprintCmd(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: chronicle <watch|collect|export-sporeprint> [flags]")
	os.Exit(1)
}

func watchCmd(args []string) {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	settingsPath := fs.String("settings", "chronicle-settings.yaml", "path to chronicle-settings.yaml")
	dbPath := fs.String("db", "chronicle.db", "path to Chronicle's own bbolt file")
	httpAddr := fs.String("http-addr", ":9090", "Prometheus /metrics listen address")
	fs.Parse(args)

	settings, err := chronicle.LoadSettings(*settingsPath)
	if err != nil {
		log.Fatalf("chronicle: %v", err)
	}
	pub, priv, err := settings.MetricsKeyPair()
	if err != nil {
		log.Fatalf("chronicle: %v", err)
	}

	store, err := storage.Open(*dbPath)
	if err != nil {
		log.Fatalf("chronicle: open storage: %v", err)
	}
	defer store.Close()

	syncer := chronicle.NewSyncer(store, settings.NodeAddress)
	exporter := chronicle.NewExporter()

	http.Handle("/metrics", exporter.Handler())
	go func() {
		log.Printf("chronicle: serving Prometheus metrics on %s", *httpAddr)
		if err := http.ListenAndServe(*httpAddr, nil); err != nil {
			log.Fatalf("chronicle: http: %v", err)
		}
	}()

	ctx := context.Background()
	cycle := func() {
		fetched, err := syncer.Pull(ctx)
		if err != nil {
			log.Printf("chronicle: pull failed: %v", err)
			return
		}
		if fetched > 0 {
			log.Printf("chronicle: fetched %d new metrics object(s)", fetched)
		}
		snapshots, err := chronicle.ReadSnapshots(store, pub, priv)
		if err != nil {
			log.Printf("chronicle: read snapshots failed: %v", err)
			return
		}
		for _, s := range snapshots {
			exporter.Observe(s)
		}
	}

	cycle()
	ticker := time.NewTicker(pullInterval)
	defer ticker.Stop()
	for range ticker.C {
		cycle()
	}
}

// collectCmd is the one-shot mode for sporebiome: one pull from the node in
// the settings, then sporeprint.csv and metrics.csv, then exit. A node that
// does not answer within --contact-timeout makes it exit with an error, so
// the biome can try another node.
func collectCmd(args []string) {
	fs := flag.NewFlagSet("collect", flag.ExitOnError)
	settingsPath := fs.String("settings", "chronicle-settings.yaml", "path to chronicle-settings.yaml")
	dbPath := fs.String("db", "chronicle.db", "path to Chronicle's own bbolt file")
	out := fs.String("out", "sporeprint.csv", "output CSV path")
	metricsOut := fs.String("metrics-out", "metrics.csv", "output path of the per-snapshot metrics CSV")
	contactTimeout := fs.Duration("contact-timeout", 2*time.Second, "how long to wait for the node's first answer")
	fs.Parse(args)

	settings, err := chronicle.LoadSettings(*settingsPath)
	if err != nil {
		log.Fatalf("chronicle: %v", err)
	}
	pub, priv, err := settings.MetricsKeyPair()
	if err != nil {
		log.Fatalf("chronicle: %v", err)
	}
	store, err := storage.Open(*dbPath)
	if err != nil {
		log.Fatalf("chronicle: open storage: %v", err)
	}
	defer store.Close()

	syncer := chronicle.NewSyncer(store, settings.NodeAddress)
	syncer.ContactTimeout = *contactTimeout
	fetched, err := syncer.Pull(context.Background())
	if err != nil {
		store.Close()
		log.Fatalf("chronicle: pull from %s failed: %v", settings.NodeAddress, err)
	}
	log.Printf("chronicle: fetched %d metrics object(s) from %s", fetched, settings.NodeAddress)
	writeSporeprint(store, pub, priv, *out, *metricsOut)
}

func exportSporeprintCmd(args []string) {
	fs := flag.NewFlagSet("export-sporeprint", flag.ExitOnError)
	settingsPath := fs.String("settings", "chronicle-settings.yaml", "path to chronicle-settings.yaml")
	dbPath := fs.String("db", "chronicle.db", "path to Chronicle's own bbolt file")
	out := fs.String("out", "sporeprint.csv", "output CSV path")
	metricsOut := fs.String("metrics-out", "metrics.csv", "output path of the per-snapshot metrics CSV")
	fs.Parse(args)

	settings, err := chronicle.LoadSettings(*settingsPath)
	if err != nil {
		log.Fatalf("chronicle: %v", err)
	}
	pub, priv, err := settings.MetricsKeyPair()
	if err != nil {
		log.Fatalf("chronicle: %v", err)
	}
	store, err := storage.Open(*dbPath)
	if err != nil {
		log.Fatalf("chronicle: open storage: %v", err)
	}
	defer store.Close()
	writeSporeprint(store, pub, priv, *out, *metricsOut)
}

func writeSporeprint(store *storage.Store, pub, priv [32]byte, out, metricsOut string) {
	snapshots, err := chronicle.ReadSnapshots(store, pub, priv)
	if err != nil {
		store.Close()
		log.Fatalf("chronicle: %v", err)
	}
	if err := chronicle.WriteSporeprintCSV(snapshots, out); err != nil {
		store.Close()
		log.Fatalf("chronicle: %v", err)
	}
	if err := chronicle.WriteMetricsCSV(snapshots, metricsOut); err != nil {
		store.Close()
		log.Fatalf("chronicle: %v", err)
	}
	log.Printf("chronicle: wrote %s and %s (%d snapshot(s))", out, metricsOut, len(snapshots))
}
