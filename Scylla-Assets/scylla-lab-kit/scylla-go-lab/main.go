// scylla-lab: synthetic ScyllaDB workloads for learning the ScyllaDB Monitoring (Grafana) dashboards.
//
// Concurrency model (goroutines + channels):
//
//		producer goroutine ──jobs chan──▶ N worker goroutines ("concurrent users") ──results chan──▶ aggregator goroutine
//
//	  - The producer decides WHICH partition each request hits (that is what makes a scenario
//	    hot, balanced or skewed) and paces requests to the target rate.
//	  - Each worker owns no state; it takes a job, runs it against ScyllaDB and reports latency,
//	    error and the coordinator node that served it.
//	  - The aggregator prints client-side throughput, latency percentiles and the coordinator
//	    split every few seconds, so you can compare it with Grafana.
//
// Scenarios (-mode):
//
//	setup               create keyspace "lab" (vnodes, RF from -rf) and table lab.kv
//	load                insert keys 1..-keys
//	balanced            uniform keys: load spread evenly over partitions and nodes
//	hot-partition       -hot-pct % of requests hit -hot-keys partitions; the rest are uniform
//	balanced-replica    requests split 50/50 between keys owned by each node (computed from the token ring)
//	imbalanced-replica  -skew % of requests go to keys owned by -target, across MANY partitions
//	coordinator-skew    uniform keys, but every request is coordinated by -target (token-awareness off)
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gocql/gocql"
)

const (
	keyspace  = "lab"
	insertCQL = "INSERT INTO lab.kv (id, payload) VALUES (?, ?)"
	selectCQL = "SELECT id, payload FROM lab.kv WHERE id = ?"
)

type config struct {
	mode     string
	hosts    []string
	dc       string
	rf       int
	keys     int64
	workers  int
	rate     int
	duration time.Duration
	readPct  int
	payload  int
	cl       gocql.Consistency
	hotKeys  int64
	hotPct   int
	skew     int
	target   string
	report   time.Duration
	nat      map[string]endpoint // node IP -> address reachable from this machine
}

// endpoint is a host:port the client can actually dial (e.g. a Docker published port).
type endpoint struct {
	ip   net.IP
	port int
}

// op is one unit of work sent from the producer to a worker.
type op struct {
	key   int64
	write bool
}

// result is what a worker reports back to the aggregator.
type result struct {
	latency time.Duration
	err     error
	host    string // coordinator that served the request
	write   bool
}

// picker chooses the partition key for the next request; scenarios differ only here.
type picker func(r *mrand.Rand) int64

func main() {
	cfg := parseFlags()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch cfg.mode {
	case "setup":
		err = setup(cfg)
	case "load", "balanced", "hot-partition", "balanced-replica", "imbalanced-replica", "coordinator-skew":
		err = runWorkload(ctx, cfg)
	default:
		err = fmt.Errorf("unknown -mode %q", cfg.mode)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func parseFlags() config {
	var c config
	var hosts, cl string
	flag.StringVar(&c.mode, "mode", "", "setup | load | balanced | hot-partition | balanced-replica | imbalanced-replica | coordinator-skew")
	flag.StringVar(&hosts, "hosts", "172.30.0.2,172.30.0.3,172.30.0.4", "comma-separated node IPs")
	flag.StringVar(&c.dc, "dc", "datacenter1", "datacenter name")
	flag.IntVar(&c.rf, "rf", 1, "replication factor for keyspace lab (1 makes replica imbalance visible per node)")
	flag.Int64Var(&c.keys, "keys", 200000, "number of partitions (keys 1..N)")
	flag.IntVar(&c.workers, "workers", 64, "concurrent users (worker goroutines)")
	flag.IntVar(&c.rate, "rate", 2000, "target requests/s across all workers (0 = as fast as possible)")
	flag.DurationVar(&c.duration, "duration", 5*time.Minute, "how long to run (ignored by load)")
	flag.IntVar(&c.readPct, "read-pct", 75, "percentage of requests that are reads (load mode is always 100% writes)")
	flag.IntVar(&c.payload, "payload", 512, "payload size in bytes")
	flag.StringVar(&cl, "cl", "ONE", "consistency level: ONE | QUORUM | ALL | LOCAL_QUORUM")
	flag.Int64Var(&c.hotKeys, "hot-keys", 1, "hot-partition: number of hot partitions")
	flag.IntVar(&c.hotPct, "hot-pct", 90, "hot-partition: percentage of requests sent to the hot partitions")
	flag.IntVar(&c.skew, "skew", 90, "imbalanced-replica: percentage of requests sent to keys owned by -target")
	flag.StringVar(&c.target, "target", "172.30.0.2", "imbalanced-replica / coordinator-skew: node to overload")
	flag.DurationVar(&c.report, "report", 5*time.Second, "reporting interval")
	var nat string
	flag.StringVar(&nat, "nat", "172.30.0.2=127.0.0.1:9042,172.30.0.3=127.0.0.1:9043,172.30.0.4=127.0.0.1:9044",
		"map node IPs to reachable host:port (for running on macOS against Docker published ports); empty = connect directly")
	flag.Parse()

	if c.mode == "" {
		flag.Usage()
		os.Exit(2)
	}
	c.hosts = strings.Split(hosts, ",")
	cons, err := gocql.ParseConsistencyWrapper(cl)
	if err != nil {
		fmt.Fprintln(os.Stderr, "invalid -cl:", err)
		os.Exit(2)
	}
	c.cl = cons
	c.nat = map[string]endpoint{}
	for _, pair := range strings.Split(nat, ",") {
		if strings.TrimSpace(pair) == "" {
			continue
		}
		from, to, ok := strings.Cut(strings.TrimSpace(pair), "=")
		host, portStr, err := net.SplitHostPort(to)
		port, perr := strconv.Atoi(portStr)
		ip := net.ParseIP(host)
		if !ok || err != nil || perr != nil || ip == nil || net.ParseIP(from) == nil {
			fmt.Fprintf(os.Stderr, "invalid -nat entry %q (want nodeIP=ip:port)\n", pair)
			os.Exit(2)
		}
		c.nat[from] = endpoint{ip: ip, port: port}
	}
	if c.workers < 1 {
		c.workers = 1
	}
	return c
}

// dialAddr returns the address to dial for a node IP, applying -nat if set.
func (c config) dialAddr(nodeIP string) string {
	if e, ok := c.nat[nodeIP]; ok {
		return net.JoinHostPort(e.ip.String(), strconv.Itoa(e.port))
	}
	return nodeIP
}

// newSession builds a session. With coordinatorOnly set, the driver may talk ONLY to that host and
// does not route by token, so that host coordinates every request.
func newSession(cfg config, coordinatorOnly string) (*gocql.Session, error) {
	contacts := make([]string, 0, len(cfg.hosts))
	for _, h := range cfg.hosts {
		contacts = append(contacts, cfg.dialAddr(h))
	}
	if len(cfg.nat) > 0 {
		// gocql requires one port across contact points, but published ports differ per node.
		// One contact point is enough: the driver discovers the other nodes and -nat translates them.
		contacts = contacts[:1]
	}
	cluster := gocql.NewCluster(contacts...)
	cluster.Consistency = cfg.cl
	cluster.Timeout = 5 * time.Second
	cluster.ConnectTimeout = 10 * time.Second
	if len(cfg.nat) > 0 {
		// Nodes advertise their Docker IPs (172.30.0.x); rewrite them to the published ports.
		cluster.AddressTranslator = gocql.AddressTranslatorFunc(func(addr net.IP, port int) (net.IP, int) {
			if e, ok := cfg.nat[addr.String()]; ok {
				return e.ip, e.port
			}
			return addr, port
		})
		// The shard-aware port (19042) is not published, so use the regular CQL port only.
		cluster.DisableShardAwarePort = true
	}
	if coordinatorOnly != "" {
		cluster.Hosts = []string{cfg.dialAddr(coordinatorOnly)}
		cluster.HostFilter = gocql.WhiteListHostFilter(coordinatorOnly)
		cluster.PoolConfig.HostSelectionPolicy = gocql.RoundRobinHostPolicy()
	} else {
		cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	}
	return cluster.CreateSession()
}

func setup(cfg config) error {
	s, err := newSession(cfg, "")
	if err != nil {
		return err
	}
	defer s.Close()

	// tablets are disabled so ownership follows the vnode token ring, which this tool reads to
	// build the replica scenarios.
	stmts := []string{
		fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', '%s': %d} AND tablets = {'enabled': false}",
			keyspace, cfg.dc, cfg.rf),
		"CREATE TABLE IF NOT EXISTS lab.kv (id bigint PRIMARY KEY, payload blob)",
	}
	for _, q := range stmts {
		fmt.Println(q)
		if err := s.Query(q).Exec(); err != nil {
			return fmt.Errorf("%w\nhint: to change RF, drop the keyspace first: DROP KEYSPACE lab;", err)
		}
	}
	fmt.Printf("Setup done (RF=%d). Next: -mode load\n", cfg.rf)
	return nil
}

func runWorkload(parent context.Context, cfg config) error {
	coordinator := ""
	if cfg.mode == "coordinator-skew" {
		coordinator = cfg.target
	}
	s, err := newSession(cfg, coordinator)
	if err != nil {
		return err
	}
	defer s.Close()

	ctx := parent
	if cfg.mode != "load" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, cfg.duration)
		defer cancel()
	}

	pick, err := buildPicker(cfg)
	if err != nil {
		return err
	}

	payload := make([]byte, cfg.payload)
	_, _ = rand.Read(payload)

	jobs := make(chan op, cfg.workers*2)
	results := make(chan result, cfg.workers*4)
	summary := make(chan string)

	fmt.Printf("mode=%s workers=%d rate=%s cl=%s keys=%d duration=%s\n",
		cfg.mode, cfg.workers, rateLabel(cfg.rate), cfg.cl, cfg.keys, durLabel(cfg))

	go aggregate(results, cfg.report, summary)

	var wg sync.WaitGroup
	for i := 0; i < cfg.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker(ctx, s, cfg, jobs, results, payload)
		}()
	}

	if cfg.mode == "load" {
		go produceSequential(ctx, cfg, jobs)
	} else {
		go produce(ctx, cfg, pick, jobs)
	}

	wg.Wait()      // workers exit when jobs is closed
	close(results) // lets the aggregator finish
	fmt.Println(<-summary)
	return nil
}

// produce paces jobs to cfg.rate using a 1 ms ticker and a fractional accumulator.
// If workers fall behind, sends block and the effective rate drops, just like real clients.
func produce(ctx context.Context, cfg config, pick picker, jobs chan<- op) {
	defer close(jobs)
	r := mrand.New(mrand.NewPCG(uint64(time.Now().UnixNano()), 42))
	send := func() bool {
		j := op{key: pick(r), write: r.IntN(100) >= cfg.readPct}
		select {
		case jobs <- j:
			return true
		case <-ctx.Done():
			return false
		}
	}
	if cfg.rate <= 0 {
		for send() {
		}
		return
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	perTick := float64(cfg.rate) / 1000
	acc := 0.0
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			acc += perTick
			for acc >= 1 {
				acc--
				if !send() {
					return
				}
			}
		}
	}
}

// produceSequential emits every key once, as writes, for the load phase.
func produceSequential(ctx context.Context, cfg config, jobs chan<- op) {
	defer close(jobs)
	for k := int64(1); k <= cfg.keys; k++ {
		select {
		case jobs <- op{key: k, write: true}:
		case <-ctx.Done():
			return
		}
	}
}

// worker is one concurrent user: it executes jobs until the channel closes.
func worker(ctx context.Context, s *gocql.Session, cfg config, jobs <-chan op, results chan<- result, payload []byte) {
	for j := range jobs {
		if ctx.Err() != nil {
			continue // drain without issuing requests once we are stopping
		}
		var q *gocql.Query
		if j.write {
			q = s.Query(insertCQL, j.key, payload)
		} else {
			q = s.Query(selectCQL, j.key)
		}
		q = q.WithContext(ctx).Consistency(cfg.cl).Idempotent(true)

		start := time.Now()
		iter := q.Iter()
		if !j.write {
			var id int64
			var p []byte
			iter.Scan(&id, &p)
		}
		err := iter.Close()
		lat := time.Since(start)

		host := "?"
		if h := iter.Host(); h != nil {
			host = h.RPCAddress().String() // node's own IP, not the translated localhost address
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			continue // stopping, not a server error
		}
		results <- result{latency: lat, err: err, host: host, write: j.write}
	}
}

// aggregate prints a line per interval and a summary at the end.
func aggregate(results <-chan result, every time.Duration, summary chan<- string) {
	type window struct {
		lat     []time.Duration
		errs    int
		reads   int
		writes  int
		byHost  map[string]int
		lastErr string
	}
	newWindow := func() *window { return &window{byHost: map[string]int{}} }
	w := newWindow()
	var totalOK, totalErr int
	var all []time.Duration
	started := time.Now()

	flush := func() {
		n := len(w.lat)
		sec := every.Seconds()
		line := fmt.Sprintf("[%s] %7.0f ops/s (r %5.0f / w %5.0f)  err=%d  p50=%s p95=%s p99=%s  coordinators: %s",
			time.Now().Format("15:04:05"), float64(n)/sec, float64(w.reads)/sec, float64(w.writes)/sec, w.errs,
			fmtDur(percentile(w.lat, 50)), fmtDur(percentile(w.lat, 95)), fmtDur(percentile(w.lat, 99)),
			hostSplit(w.byHost, n+w.errs))
		if w.lastErr != "" {
			line += "  lastErr=" + w.lastErr
		}
		fmt.Println(line)
		w = newWindow()
	}

	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case r, ok := <-results:
			if !ok {
				flush()
				elapsed := time.Since(started).Seconds()
				summary <- fmt.Sprintf("TOTAL: %d ok, %d errors in %.0fs (%.0f ops/s)  p50=%s p99=%s",
					totalOK, totalErr, elapsed, float64(totalOK)/elapsed,
					fmtDur(percentile(all, 50)), fmtDur(percentile(all, 99)))
				return
			}
			w.byHost[r.host]++
			if r.err != nil {
				w.errs++
				totalErr++
				w.lastErr = r.err.Error()
				continue
			}
			totalOK++
			w.lat = append(w.lat, r.latency)
			if len(all) < 2_000_000 {
				all = append(all, r.latency)
			}
			if r.write {
				w.writes++
			} else {
				w.reads++
			}
		case <-tick.C:
			flush()
		}
	}
}

// ---------- scenario pickers ----------

func buildPicker(cfg config) (picker, error) {
	uniform := func(r *mrand.Rand) int64 { return 1 + r.Int64N(cfg.keys) }

	switch cfg.mode {
	case "load", "balanced", "coordinator-skew":
		return uniform, nil

	case "hot-partition":
		hot := cfg.hotKeys
		if hot < 1 {
			hot = 1
		}
		if owner, err := ringOwner(cfg); err == nil {
			for k := int64(1); k <= hot && k <= 5; k++ {
				if t, err := tokenOf(cfg, k); err == nil {
					fmt.Printf("hot partition id=%d lives on %s (verify: nodetool getendpoints lab kv %d)\n", k, owner(t), k)
				}
			}
		}
		return func(r *mrand.Rand) int64 {
			if r.IntN(100) < cfg.hotPct {
				return 1 + r.Int64N(hot)
			}
			return uniform(r)
		}, nil

	case "balanced-replica", "imbalanced-replica":
		if cfg.rf != 1 {
			fmt.Println("note: with RF > 1 each key lives on several nodes, so replica skew is clearest with -rf 1 (DROP KEYSPACE lab; then setup -rf 1)")
		}
		byOwner, err := keysByOwner(cfg)
		if err != nil {
			return nil, err
		}
		hosts := make([]string, 0, len(byOwner))
		for h, ks := range byOwner {
			hosts = append(hosts, h)
			fmt.Printf("node %s owns %d of the %d keys\n", h, len(ks), cfg.keys)
		}
		sort.Strings(hosts)
		if cfg.mode == "balanced-replica" {
			return func(r *mrand.Rand) int64 {
				ks := byOwner[hosts[r.IntN(len(hosts))]]
				return ks[r.IntN(len(ks))]
			}, nil
		}
		hotKeys, ok := byOwner[cfg.target]
		if !ok {
			return nil, fmt.Errorf("-target %s owns no keys; owners are %v", cfg.target, hosts)
		}
		var cold []int64
		for h, ks := range byOwner {
			if h != cfg.target {
				cold = append(cold, ks...)
			}
		}
		fmt.Printf("sending %d%% of requests to %d partitions owned by %s\n", cfg.skew, len(hotKeys), cfg.target)
		return func(r *mrand.Rand) int64 {
			if len(cold) == 0 || r.IntN(100) < cfg.skew {
				return hotKeys[r.IntN(len(hotKeys))]
			}
			return cold[r.IntN(len(cold))]
		}, nil
	}
	return nil, fmt.Errorf("no picker for mode %q", cfg.mode)
}

// ---------- token ring: which node owns which key (vnodes, primary replica) ----------

type ringEntry struct {
	token int64
	host  string
}

// ringOwner reads every node's vnode tokens through a single host (system.local = that host,
// system.peers = everyone else) and returns a lookup from partition token to owning node.
func ringOwner(cfg config) (func(int64) string, error) {
	s, err := newSession(cfg, cfg.hosts[0])
	if err != nil {
		return nil, err
	}
	defer s.Close()

	var ring []ringEntry
	add := func(q string) error {
		iter := s.Query(q).Iter()
		var addr net.IP
		var tokens []string
		for iter.Scan(&addr, &tokens) {
			for _, t := range tokens {
				v, err := strconv.ParseInt(t, 10, 64)
				if err != nil {
					return err
				}
				ring = append(ring, ringEntry{token: v, host: addr.String()})
			}
			tokens = nil
		}
		return iter.Close()
	}
	if err := add("SELECT rpc_address, tokens FROM system.local"); err != nil {
		return nil, err
	}
	if err := add("SELECT rpc_address, tokens FROM system.peers"); err != nil {
		return nil, err
	}
	if len(ring) == 0 {
		return nil, errors.New("no tokens found in system.local/system.peers")
	}
	sort.Slice(ring, func(i, j int) bool { return ring[i].token < ring[j].token })
	return func(t int64) string {
		i := sort.Search(len(ring), func(i int) bool { return ring[i].token >= t })
		if i == len(ring) {
			i = 0 // wrap around the ring
		}
		return ring[i].host
	}, nil
}

func tokenOf(cfg config, key int64) (int64, error) {
	s, err := newSession(cfg, "")
	if err != nil {
		return 0, err
	}
	defer s.Close()
	var t int64
	err = s.Query("SELECT token(id) FROM lab.kv WHERE id = ?", key).Scan(&t)
	return t, err
}

// keysByOwner scans lab.kv once and groups loaded keys by the node that owns them.
func keysByOwner(cfg config) (map[string][]int64, error) {
	owner, err := ringOwner(cfg)
	if err != nil {
		return nil, fmt.Errorf("reading token ring: %w", err)
	}
	s, err := newSession(cfg, "")
	if err != nil {
		return nil, err
	}
	defer s.Close()

	fmt.Println("mapping keys to owner nodes (scanning lab.kv)...")
	out := map[string][]int64{}
	iter := s.Query("SELECT id, token(id) FROM lab.kv").PageSize(5000).Iter()
	var id, tok int64
	for iter.Scan(&id, &tok) {
		h := owner(tok)
		out[h] = append(out[h], id)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, errors.New("lab.kv is empty: run -mode load first")
	}
	return out, nil
}

// ---------- formatting helpers ----------

func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	c := append([]time.Duration(nil), d...)
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	idx := int(p / 100 * float64(len(c)))
	if idx >= len(c) {
		idx = len(c) - 1
	}
	return c[idx]
}

func fmtDur(d time.Duration) string {
	return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000)
}

func hostSplit(m map[string]int, total int) string {
	if total == 0 {
		return "-"
	}
	hosts := make([]string, 0, len(m))
	for h := range m {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	parts := make([]string, 0, len(hosts))
	for _, h := range hosts {
		parts = append(parts, fmt.Sprintf("%s=%d%%", h, m[h]*100/total))
	}
	return strings.Join(parts, " ")
}

func rateLabel(r int) string {
	if r <= 0 {
		return "unlimited"
	}
	return strconv.Itoa(r) + "/s"
}

func durLabel(cfg config) string {
	if cfg.mode == "load" {
		return "until all keys written"
	}
	return cfg.duration.String()
}
