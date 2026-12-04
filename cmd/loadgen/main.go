// Command loadgen places orders against a running pipeline and reports
// end-to-end saga latency and throughput.
//
//	loadgen -api http://localhost:8080 -n 2000 -c 32
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/loadgen"
)

func main() {
	var cfg loadgen.Config
	flag.StringVar(&cfg.API, "api", "http://localhost:8080", "order service base URL")
	flag.IntVar(&cfg.Orders, "n", 1000, "orders to place")
	flag.IntVar(&cfg.Concurrency, "c", 32, "concurrent workers")
	flag.Float64Var(&cfg.Rate, "rate", 0, "target orders per second (0 = as fast as possible)")
	flag.StringVar(&cfg.Token, "token", "tok_visa", "payment token (tok_declined, tok_gateway_down, ...)")
	flag.StringVar(&cfg.SKU, "sku", "SKU-STICKER", "SKU to order")
	flag.StringVar(&cfg.Country, "country", "US", "ship country (AQ fails shipping)")
	flag.DurationVar(&cfg.Timeout, "timeout", 5*time.Minute, "how long to wait for orders to finish")
	asJSON := flag.Bool("json", false, "print the report as JSON")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	rep, err := loadgen.Run(ctx, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
	} else {
		fmt.Print(rep.Markdown())
	}
	if rep.Unfinished > 0 || rep.PlaceErrors > 0 {
		os.Exit(2)
	}
}
