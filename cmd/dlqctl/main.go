// Command dlqctl inspects and replays dead-lettered messages.
//
//	dlqctl list [-status pending] [-consumer payment] [-limit 50]
//	dlqctl show <id>
//	dlqctl replay <id>... | dlqctl replay -all [-consumer payment]
//	dlqctl discard <id>...
//	dlqctl stuck [-min-age 30s] [-limit 20]
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mananbatraa/event-order-pipeline/internal/app"
	"github.com/mananbatraa/event-order-pipeline/internal/config"
	"github.com/mananbatraa/event-order-pipeline/internal/db"
	"github.com/mananbatraa/event-order-pipeline/internal/dlq"
	"github.com/mananbatraa/event-order-pipeline/internal/messaging"
	"github.com/mananbatraa/event-order-pipeline/internal/orders"
)

const usage = `usage:
  dlqctl list [-status pending|replayed|discarded] [-consumer NAME] [-limit N]
  dlqctl show ID
  dlqctl replay ID... | -all [-consumer NAME]
  dlqctl discard ID...
  dlqctl stuck [-min-age 30s] [-limit 20]

environment: DATABASE_URL (required), NATS_URL (default nats://127.0.0.1:4222)`

func main() {
	app.Main(func(ctx context.Context) error { return run(ctx, os.Args[1:], os.Stdout) })
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	env := config.FromOS()
	dbURL := env.Required("DATABASE_URL")
	natsURL := env.String("NATS_URL", "nats://127.0.0.1:4222")
	if err := env.Err(); err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	pool, err := db.Open(cctx, dbURL, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := &dlq.Store{Pool: pool}

	cmd, rest := args[0], args[1:]
	switch cmd {
	case "list":
		fs := flag.NewFlagSet("list", flag.ContinueOnError)
		status := fs.String("status", "pending", "status filter (empty for all)")
		consumer := fs.String("consumer", "", "consumer filter")
		limit := fs.Int("limit", 50, "max rows")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		list, err := store.List(ctx, dlq.Filter{Status: dlq.Status(*status), Consumer: *consumer, Limit: *limit})
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tCONSUMER\tSUBJECT\tATTEMPTS\tSTATUS\tDEAD AT\tERROR")
		for _, d := range list {
			fmt.Fprintf(tw, "%d\t%s\t%s\t%d\t%s\t%s\t%s\n", d.ID, d.Consumer, d.OriginalSubject, d.Attempts, d.Status,
				d.DeadAt.Format(time.RFC3339), truncate(d.Error, 80))
		}
		return tw.Flush()
	case "stuck":
		fs := flag.NewFlagSet("stuck", flag.ContinueOnError)
		minAge := fs.Duration("min-age", orders.DefaultStuckMinAge, "report orders without progress for this long")
		limit := fs.Int("limit", 20, "max orders (at most 100)")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		if fs.NArg() > 0 {
			return fmt.Errorf("stuck takes no arguments, got %q", fs.Args())
		}
		if *minAge <= 0 {
			return errors.New("-min-age must be positive")
		}
		return printStuck(ctx, out, &orders.Store{Pool: pool}, store, orders.StuckFilter{MinAge: *minAge, Limit: *limit})
	case "show":
		ids, err := parseIDs(rest)
		if err != nil || len(ids) != 1 {
			return errors.New("show takes exactly one id")
		}
		d, err := store.Get(ctx, ids[0])
		if err != nil {
			return err
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(d)
	case "replay", "discard":
		fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
		all := fs.Bool("all", false, "every pending dead letter (replay only)")
		consumer := fs.String("consumer", "", "with -all: only this consumer")
		if err := fs.Parse(rest); err != nil {
			return err
		}
		ids, err := parseIDs(fs.Args())
		if err != nil {
			return err
		}
		if *all {
			if cmd != "replay" {
				return errors.New("-all is only supported by replay")
			}
			list, err := store.List(ctx, dlq.Filter{Status: dlq.StatusPending, Consumer: *consumer, Limit: 500})
			if err != nil {
				return err
			}
			for _, d := range list {
				ids = append(ids, d.ID)
			}
		}
		if len(ids) == 0 {
			return errors.New("no dead letters selected")
		}
		if cmd == "discard" {
			for _, id := range ids {
				if err := store.Discard(ctx, id); err != nil {
					return fmt.Errorf("discard %d: %w", id, err)
				}
				fmt.Fprintf(out, "discarded %d\n", id)
			}
			return nil
		}
		nc, js, err := messaging.Connect(natsURL, "dlqctl")
		if err != nil {
			return err
		}
		defer nc.Close()
		store.Publisher = messaging.Publisher{JS: js}
		failed := 0
		for _, id := range ids {
			d, err := store.Replay(ctx, id)
			if err != nil {
				failed++
				fmt.Fprintf(out, "replay %d failed: %v\n", id, err)
				continue
			}
			fmt.Fprintf(out, "replayed %d -> %s (replay #%d)\n", d.ID, d.OriginalSubject, d.ReplayCount)
		}
		if failed > 0 {
			return fmt.Errorf("%d of %d replays failed", failed, len(ids))
		}
		return nil
	default:
		return fmt.Errorf("unknown command %q\n%s", cmd, usage)
	}
}

func parseIDs(args []string) ([]int64, error) {
	ids := make([]int64, 0, len(args))
	for _, a := range args {
		id, err := strconv.ParseInt(a, 10, 64)
		if err != nil || id < 1 {
			return nil, fmt.Errorf("invalid id %q", a)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// printStuck lists stuck orders, most urgent first, with the pending dead
// letters that block each one: the same view as the dashboard's panel, for
// an operator at a terminal. Replay the listed ids with dlqctl replay.
func printStuck(ctx context.Context, out io.Writer, orderStore *orders.Store, dlqStore *dlq.Store, f orders.StuckFilter) error {
	stuck, err := orderStore.Stuck(ctx, f)
	if err != nil {
		return err
	}
	pending, err := dlqStore.List(ctx, dlq.Filter{Status: dlq.StatusPending, Limit: 500})
	if err != nil {
		return err
	}
	byOrder := map[string][]string{}
	for _, d := range pending {
		if d.OrderID != nil {
			k := d.OrderID.String()
			byOrder[k] = append(byOrder[k], fmt.Sprintf("%d (%s)", d.ID, d.Consumer))
		}
	}
	if len(stuck) == 0 {
		_, err := fmt.Fprintln(out, "no stuck orders")
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ORDER\tSTATUS\tREASON\tIN STATE\tOVERDUE\tTIMEOUTS\tDEAD LETTERS")
	for _, o := range stuck {
		overdue, dead := "-", "-"
		if o.OverdueSeconds > 0 {
			overdue = seconds(o.OverdueSeconds)
		}
		if refs := byOrder[o.ID.String()]; len(refs) > 0 {
			dead = strings.Join(refs, ", ")
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\n", o.ID, o.Status, o.Reason, seconds(o.StuckForSeconds), overdue, o.Timeouts, dead)
	}
	return tw.Flush()
}

// seconds renders an age in whole seconds as a Go duration ("1m5s").
func seconds(s float64) string { return (time.Duration(s) * time.Second).String() }

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}
