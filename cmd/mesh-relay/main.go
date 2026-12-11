// Command mesh-relay is the SIERRA Mesh Relay: the service MeshCore gateway
// bridges dial out to, and that authenticated clients reach a node through.
// The relay itself is the library github.com/sierragridteam/sierra-meshrelay/relay;
// see docs/relay.md there. This command wires it into sierra-data's prefab
// config and deploy handoff.
//
// It is a separate process from cmd/server on purpose — a relay crash must not
// touch the hazard feeds. It still runs on prefab like the Grid: prefab owns
// the HTTP server, config (prefab.yaml's meshRelay section, PF__MESH_RELAY__*
// overrides), logging, and the relay's lifecycle (it is a prefab plugin).
//
//	mesh-relay                    # serve (activate at boot)
//	mesh-relay --standby          # prepare; wait on the control port for POST /activate
//	mesh-relay token -name dpup   # mint a bootstrap admin token + its hash
//
// The lifecycle is internal/handoff's, like the Grid's.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"runtime/debug"
	"sync"
	"time"
	_ "time/tzdata" // the checks' quiet hours are read in a named zone; the image has no zoneinfo

	"github.com/dpup/prefab"
	"github.com/dpup/prefab/logging"

	"github.com/sierragridteam/sierra-data/internal/config"
	"github.com/sierragridteam/sierra-data/internal/handoff"
	"github.com/sierragridteam/sierra-data/internal/relaychecks"
	"github.com/sierragridteam/sierra-data/internal/relayheard"
	"github.com/sierragridteam/sierra-data/internal/relaytelemetry"

	meshrelay "github.com/sierragridteam/sierra-meshrelay/relay"
)

const defaultPort = 8090

func main() {
	if len(os.Args) > 1 && os.Args[1] == "token" {
		mintAdmin(os.Args[2:])
		return
	}
	fs := flag.NewFlagSet("mesh-relay", flag.ExitOnError)
	standby := fs.Bool("standby", false,
		"start in STANDBY: prepare without opening relay.db and wait for POST /activate on the control port")
	_ = fs.Parse(os.Args[1:])

	ctx := logging.With(context.Background(), logging.NewProdLogger())
	logging.Infow(ctx, "Starting the SIERRA Mesh Relay", "standby", *standby)

	relayCfg := config.LoadMeshRelayConfig()
	config.RegisterPrefabNamespaces()

	app, err := prepareRelay(ctx, relayCfg)
	if err != nil {
		log.Fatalf("Invalid meshRelay config: %v", err)
	}
	opts := handoff.Options{Service: "mesh-relay", Standby: *standby}
	if ctl := relayCfg.Control; ctl.Enabled() {
		opts.Addr = fmt.Sprintf(":%d", ctl.Port)
		opts.TokenSha256 = ctl.TokenSha256
	}
	ctrl, err := handoff.New(ctx, app, opts)
	if err != nil {
		logging.Errorw(ctx, "Invalid deployment control configuration", "error", err)
		log.Fatalf("Invalid deployment control configuration: %v", err)
	}
	app.onFatal = ctrl.Fail
	os.Exit(ctrl.Run(ctx))
}

// relayApp is the relay as internal/handoff drives it: prepareRelay checks
// config and opens nothing; Activate opens relay.db and serves; Quiesce
// closes every session, flushes the audit queue and releases relay.db.
type relayApp struct {
	ctx         context.Context
	cfg         meshrelay.Config
	control     config.ControlConfig
	storeKind   string // "sqlite" or "dynamodb"
	dbPath      string
	dynamo      config.MeshRelayDynamoDBConfig
	lockTimeout time.Duration
	port        int
	telemetry   config.MeshRelayTelemetryConfig

	// onFatal is the controller's Fail (main sets it).
	onFatal func(error)

	mu         sync.Mutex
	store      meshrelay.Storage
	relay      *meshrelay.Relay
	gate       *handoff.Gate // the relay's admission gate (Config.Gate); Quiesce closes and drains it
	serverDone chan struct{}
	// pollStop/pollDone run the telemetry poller, a background user of the
	// relay and relay.db: Quiesce stops it first.
	pollStop context.CancelFunc
	pollDone chan struct{}
	quiesced struct{ poller, gate, sessions, drained, store bool }
}

// telemetryFirstPoll waits for bridges to reconnect after a relay restart.
var telemetryFirstPoll = time.Minute

func prepareRelay(ctx context.Context, relayCfg *config.MeshRelayConfig) (*relayApp, error) {
	cfg, err := relayConfigFrom(*relayCfg)
	if err != nil {
		return nil, err
	}
	if len(cfg.BootstrapAdmins) == 0 {
		logging.Warn(ctx, "No bootstrap admins configured (meshRelay.admins); the admin API is unusable "+
			"until the clients table has an admin")
	}
	if err := checkTelemetry(ctx, relayCfg.Telemetry); err != nil {
		return nil, err
	}
	kind, err := storeKind(*relayCfg)
	if err != nil {
		return nil, err
	}
	a := &relayApp{ctx: ctx, cfg: cfg, control: relayCfg.Control, telemetry: relayCfg.Telemetry,
		storeKind: kind, dbPath: relayCfg.DBPath, dynamo: relayCfg.DynamoDB,
		lockTimeout: relayCfg.LockTimeout, port: relayCfg.Port}
	if a.dbPath == "" {
		a.dbPath = "./data/relay.db"
	}
	if a.lockTimeout <= 0 {
		a.lockTimeout = 90 * time.Second
	}
	if a.port == 0 {
		a.port = defaultPort
	}
	logging.Infow(ctx, "Relay prepared (no store opened)", "store", a.storeKind, "location", a.storeLocation(),
		"port", a.port)
	return a, nil
}

// Activate opens the store and starts serving. A failure releases what it
// opened (see gridApp.Activate for the same contract).
func (a *relayApp) Activate(actx context.Context) (err error) {
	// The lock wait logs through actx; see gridApp.Activate.
	actx = handoff.WithLoggerOf(actx, a.ctx)
	start := time.Now()
	a.mu.Lock()
	a.store, a.relay, a.gate, a.pollStop, a.pollDone = nil, nil, nil, nil, nil
	a.quiesced = struct{ poller, gate, sessions, drained, store bool }{}
	a.mu.Unlock()
	defer func() {
		// A panic is a failed activation like any other: release what was
		// opened rather than leave it running behind a "held" status.
		if r := recover(); r != nil {
			err = fmt.Errorf("panic during activation: %v\n%s", r, debug.Stack())
		}
		if err == nil {
			return
		}
		logging.Warnw(a.ctx, "Activation failed; releasing what it opened", "error", err)
		if qerr := a.Quiesce(a.ctx); qerr != nil {
			err = fmt.Errorf("%w (and releasing it failed: %w: %w)", err, handoff.ErrStillHeld, qerr)
		}
	}()

	// The listener only opens once the store's single-writer lock (the
	// SQLite file lock, or the DynamoDB instance lease) is held. The lock is
	// a second line of defence: activation itself is the coordinator's
	// decision.
	st, err := a.openStore(actx)
	if err != nil {
		return fmt.Errorf("open relay store (%s %s): %w", a.storeKind, a.storeLocation(), err)
	}
	a.mu.Lock()
	a.store = st
	a.mu.Unlock()
	logging.Infow(a.ctx, "Relay store opened", "store", a.storeKind, "location", a.storeLocation(),
		"duration", time.Since(start))

	gate := handoff.NewGate()
	cfg := a.cfg
	cfg.Gate = gate
	relay := meshrelay.New(a.ctx, cfg, st)
	a.mu.Lock()
	a.relay, a.gate = relay, gate
	a.mu.Unlock()
	server := prefab.New(
		prefab.WithContext(a.ctx),
		// meshRelay.port, not server.port: both processes read the same
		// prefab.yaml, and server.port is the Grid's.
		prefab.WithPort(a.port),
		// The relay is a plugin: it mounts its own routes (OptionProvider) and
		// prefab drives its Init/Shutdown.
		prefab.WithPlugin(relay),
	)
	// Our listener must be the one WaitListening finds.
	if err := handoff.PortFree(a.port); err != nil {
		return err
	}
	done := make(chan struct{})
	var serverErr error
	a.mu.Lock()
	a.serverDone = done
	a.mu.Unlock()
	go func() {
		serverErr = server.Start()
		if serverErr != nil {
			logging.Errorw(a.ctx, "Relay server failed", "error", serverErr)
		}
		close(done)
	}()
	if err := handoff.WaitListening(actx, a.port, done, 15*time.Second); err != nil {
		return fmt.Errorf("relay listener: %w", err)
	}
	// prefab's Start returns nil only after its own SIGTERM shutdown; an error
	// later means the relay stopped serving while holding relay.db, which the
	// pre-handoff main treated as fatal.
	go func() {
		<-done
		if serverErr != nil && a.onFatal != nil {
			a.onFatal(fmt.Errorf("relay server stopped: %w", serverErr))
		}
	}()
	a.startTelemetry(relay, st)
	logging.Infow(a.ctx, "Relay serving", "port", a.port, "activation", time.Since(start))
	return nil
}

// checkTelemetry validates meshRelay.telemetry. No token is a local relay,
// not an error: the poller stays off and says so.
func checkTelemetry(ctx context.Context, t config.MeshRelayTelemetryConfig) error {
	if len(t.Gateways) > 0 {
		return fmt.Errorf("meshRelay.telemetry.gateways was removed: every paired gateway is now polled " +
			"(pairing is the host's consent); list exceptions in meshRelay.telemetry.excludeGateways instead")
	}
	for i, gw := range t.ExcludeGateways {
		if !meshrelay.ValidGatewayName(gw) {
			return fmt.Errorf("meshRelay.telemetry.excludeGateways[%d]: %q is not a gateway name", i, gw)
		}
	}
	if t.GridURL != "" {
		u, err := url.Parse(t.GridURL)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
			return fmt.Errorf("meshRelay.telemetry.gridUrl %q must be an http(s) URL", t.GridURL)
		}
	}
	channels, err := t.HeardChannelNames()
	if err != nil {
		return err
	}
	// The library's own word on what it will ask bridges for: a name it
	// would leave out must not be a silent gap.
	if _, refused := meshrelay.HeardChannelNames(channels); len(refused) > 0 {
		return fmt.Errorf("meshRelay.telemetry.heardChannels: the relay would not ask for %q", refused)
	}
	if len(channels) > 0 && !t.Heard {
		return errors.New("meshRelay.telemetry.heardChannels needs meshRelay.telemetry.heard: " +
			"a message is reported in a heard record")
	}
	if len(channels) > 0 && t.Enabled() {
		// Names of public channels, which are configuration, not content.
		logging.Infow(ctx, "Relay heard packets: asking bridges for public channels' messages", "channels", channels)
	}
	if t.Checks.Enabled {
		cc, err := checksConfigFrom(t)
		if err == nil {
			err = cc.Validate()
		}
		if err != nil {
			return fmt.Errorf("meshRelay.telemetry.checks: %w", err)
		}
		if !t.Heard {
			// Not a warning: it would transmit from hosts' radios, and
			// write to them, to measure nothing.
			return errors.New("meshRelay.telemetry.checks.enabled needs meshRelay.telemetry.heard: " +
				"checks would be sent from hosts' radios and nothing would record whether they arrive")
		}
	}
	if !t.Enabled() {
		logging.Infow(ctx, "Relay telemetry poller off: no ingest token "+
			"(PF__MESH_RELAY__TELEMETRY__INGEST_TOKEN) or gridUrl", "repeaters", t.Repeaters)
	}
	return nil
}

// checksConfigFrom maps meshRelay.telemetry.checks onto the scheduler's
// settings: the quiet hours parsed, the time zone loaded.
func checksConfigFrom(t config.MeshRelayTelemetryConfig) (relaychecks.Config, error) {
	c := t.Checks
	out := relaychecks.Config{Channel: c.Channel, KeepChannel: c.KeepChannel, Retry: c.Retry, PerDay: c.PerDay, ExcludeGateways: t.ExcludeGateways,
		GatewayStaleAfter: t.GatewayStaleAfter, GridURL: t.GridURL, IngestToken: t.IngestToken}
	zone := c.TimeZone
	if zone == "" {
		zone = "America/Los_Angeles"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return out, fmt.Errorf("timeZone %q: %w", c.TimeZone, err)
	}
	out.Location = loc
	if (c.QuietStart == "") != (c.QuietEnd == "") {
		return out, errors.New("quietStart and quietEnd go together")
	}
	if c.QuietStart != "" {
		for _, p := range []struct {
			s   string
			dst *int
		}{{c.QuietStart, &out.QuietStart}, {c.QuietEnd, &out.QuietEnd}} {
			at, err := time.Parse("15:04", p.s)
			if err != nil {
				return out, fmt.Errorf("quiet hour %q must be HH:MM", p.s)
			}
			*p.dst = at.Hour()*60 + at.Minute()
		}
	}
	return out, nil
}

// buildChecks decides what runs for radio checks. On (and the telemetry
// has somewhere to report to): the scheduler, which also pays the removals
// owed. Otherwise NO scheduler exists, so nothing can transmit, and only a
// remover is built: a check channel left on a host's radio by an earlier
// run is still taken off at the next lease, whatever the settings now say.
func buildChecks(t config.MeshRelayTelemetryConfig, relay relaychecks.Sender, st relaychecks.Store) (*relaychecks.Scheduler, *relaychecks.Remover) {
	if t.Checks.Enabled && t.Enabled() {
		// Validated at startup (checkTelemetry).
		if cc, err := checksConfigFrom(t); err == nil && cc.Validate() == nil && t.Heard {
			return relaychecks.New(cc, relay, st), nil
		}
	}
	return nil, relaychecks.NewRemover(relay, st, nil)
}

// startRemover pays the check-channel removals owed, for a relay that runs
// no checks scheduler. It returns at once when nothing is owed.
func (a *relayApp) startRemover(rem *relaychecks.Remover) (stop context.CancelFunc, done chan struct{}) {
	ctx, cancel := context.WithCancel(a.ctx)
	d := make(chan struct{})
	go func() {
		defer close(d)
		defer func() {
			if r := recover(); r != nil {
				logging.Errorw(a.ctx, "Relay check-channel remover panicked; stopped", "panic", r, "stack", string(debug.Stack()))
			}
		}()
		rem.Run(ctx)
	}()
	return cancel, d
}

// checkStore is the relay's store as the telemetry workers use it.
type checkStore interface {
	relaytelemetry.Gateways
	relaychecks.Store
}

// startTelemetry starts the poller when it is configured.
func (a *relayApp) startTelemetry(relay *meshrelay.Relay, st checkStore) {
	if !a.telemetry.Enabled() {
		// No poller; a check channel still owed a removal is taken off all
		// the same. It reads relay.db and leases gateways, so it is stopped
		// where the poller would be.
		if _, rem := buildChecks(a.telemetry, relay, st); rem != nil {
			stop, done := a.startRemover(rem)
			a.mu.Lock()
			a.pollStop, a.pollDone = stop, done
			a.mu.Unlock()
		}
		return
	}
	var reps relaytelemetry.Repeaters
	switch {
	case a.telemetry.Repeaters && len(a.cfg.SecretKey) > 0:
		reps = relay
	case a.telemetry.Repeaters:
		logging.Warn(a.ctx, "Relay telemetry: shared repeaters are off: no secret key (PF__MESH_RELAY__SECRET_KEY), "+
			"so hosts can't share them either")
	}
	p := relaytelemetry.New(relaytelemetry.Config{ExcludeGateways: a.telemetry.ExcludeGateways,
		GatewayStaleAfter: a.telemetry.GatewayStaleAfter, Interval: a.telemetry.Interval,
		RepeaterInterval: a.telemetry.RepeaterInterval, HibernateAfter: a.telemetry.RepeaterHibernateAfter,
		Push:        a.telemetry.RepeaterPush && reps != nil,
		GridURL:     a.telemetry.GridURL,
		IngestToken: a.telemetry.IngestToken}, relay, st, reps)
	l := listener{}
	if a.telemetry.RepeaterPush && reps != nil {
		l.push = p
	}
	if a.telemetry.Heard {
		l.heard = relayheard.New(relayheard.Config{GridURL: a.telemetry.GridURL,
			IngestToken: a.telemetry.IngestToken, ExcludeGateways: a.telemetry.ExcludeGateways}, st)
	}
	if l.push != nil || l.heard != nil {
		relay.SetListener(l)
	}
	checks, remover := buildChecks(a.telemetry, relay, st)
	ctx, cancel := context.WithCancel(a.ctx)
	done := make(chan struct{})
	a.mu.Lock()
	a.pollStop, a.pollDone = cancel, done
	a.mu.Unlock()
	// The forwarder reads relay.db (the gateway list) like the poller, so
	// it shares the poller's stop: done closes when both have returned.
	var workers sync.WaitGroup
	if l.heard != nil {
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() {
				if r := recover(); r != nil {
					// Run restarts its own loop after a panic; this is
					// for one outside it.
					logging.Errorw(a.ctx, "Relay heard-packet forwarder panicked outside its loop; stopped", "panic", r,
						"stack", string(debug.Stack()))
				}
			}()
			l.heard.Run(ctx)
		}()
	}
	if remover != nil {
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() {
				if r := recover(); r != nil {
					logging.Errorw(a.ctx, "Relay check-channel remover panicked; stopped", "panic", r, "stack", string(debug.Stack()))
				}
			}()
			remover.Run(ctx)
		}()
	}
	if checks != nil {
		// It reads relay.db and leases gateways like the poller, so it
		// stops with it.
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() {
				if r := recover(); r != nil {
					logging.Errorw(a.ctx, "Relay radio checks panicked; stopped", "panic", r, "stack", string(debug.Stack()))
				}
			}()
			checks.Run(ctx)
		}()
	}
	go func() {
		defer close(done)
		defer workers.Wait()
		defer func() {
			// A poller bug must not take the relay down with it.
			if r := recover(); r != nil {
				logging.Errorw(a.ctx, "Relay telemetry poller panicked; stopped", "panic", r,
					"stack", string(debug.Stack()))
			}
		}()
		p.Run(ctx, telemetryFirstPoll)
	}()
}

// listener is the relay's one Listener: what a gateway's node sends on its
// own goes to the poller, what its radio hears to the forwarder. Either may
// be nil (its setting is off).
type listener struct {
	push  *relaytelemetry.Poller
	heard *relayheard.Forwarder
}

func (l listener) Push(p meshrelay.Push) {
	if l.push != nil {
		l.push.Push(p)
	}
}

// Heard hands a bridge's records to the forwarder. With none (the relay
// then doesn't ask for them either) it refuses, which keeps the records
// with the bridge.
func (l listener) Heard(h meshrelay.Heard) error {
	if l.heard == nil {
		return errors.New("heard packets are not taken")
	}
	return l.heard.Heard(h)
}

// Quiesce releases relay.db: stop admitting, close every session (leases end
// with relay_shutdown, bridges get 1001) and flush the audit queue, drain the
// admin API, then close the store.
func (a *relayApp) Quiesce(_ context.Context) (err error) {
	start := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	// A worker that will not stop must not keep the store's single-writer
	// lock: ECS kills the task at its stop timeout regardless, and a lease
	// left behind makes the next relay (or the import tool) wait for it to
	// go stale (the 2026-11-13 cutover). Closing the store first makes every
	// later call from the straggler fail instead of write, so the release
	// is safe even then; the error still reports the failed stop.
	defer func() {
		if err != nil && a.store != nil && !a.quiesced.store {
			if cerr := a.closeStore(); cerr != nil {
				err = fmt.Errorf("%w (and releasing the store failed: %w)", err, cerr)
			} else {
				logging.Warnw(a.ctx, "Quiesce: store released despite the failure", "error", err)
			}
		}
	}()
	// The poller holds leases and reads relay.db: stop it before either goes.
	if a.pollStop != nil && !a.quiesced.poller {
		a.pollStop()
		select {
		case <-a.pollDone:
		case <-time.After(a.control.WorkerStop()):
			logging.Errorw(a.ctx, "Quiesce: telemetry poller did not stop")
			return errors.New("telemetry poller did not stop")
		}
		logging.Info(a.ctx, "Quiesce: telemetry poller stopped")
	}
	a.quiesced.poller = true

	if a.relay != nil && !a.quiesced.gate {
		a.gate.Close()
	}
	a.quiesced.gate = true

	if a.relay != nil && !a.quiesced.sessions {
		t := time.Now()
		ctx, cancel := context.WithTimeout(a.ctx, a.control.WorkerStop())
		err := a.relay.Stop(ctx)
		cancel()
		if err != nil {
			logging.Errorw(a.ctx, "Quiesce: relay sessions did not close", "error", err,
				"liveSessions", a.relay.LiveSessions(), "duration", time.Since(t))
			return err
		}
		logging.Infow(a.ctx, "Quiesce: relay sessions closed, audit queue flushed", "duration", time.Since(t))
	}
	a.quiesced.sessions = true

	if a.relay != nil && !a.quiesced.drained {
		res := a.gate.Drain(a.control.Drain(), 2*time.Second)
		logging.Infow(a.ctx, "Quiesce: request drain complete",
			"inFlight", res.InFlight, "cancelled", res.Cancelled, "remaining", res.Remaining,
			"duration", res.Duration)
	}
	a.quiesced.drained = true

	if a.store != nil && !a.quiesced.store {
		if err := a.closeStore(); err != nil {
			return err
		}
	}
	a.quiesced.store = true
	logging.Infow(a.ctx, "Quiesce: relay store ownership released", "store", a.storeKind, "duration", time.Since(start))
	return nil
}

// closeStore releases the store's single-writer lock (the SQLite file lock,
// or the DynamoDB instance lease). Caller holds a.mu.
func (a *relayApp) closeStore() error {
	t := time.Now()
	if err := a.store.Close(); err != nil {
		logging.Errorw(a.ctx, "Quiesce: relay store close failed", "error", err)
		return fmt.Errorf("close relay store: %w", err)
	}
	a.quiesced.store = true
	logging.Infow(a.ctx, "Quiesce: relay store closed and lock released", "duration", time.Since(t))
	return nil
}

// Exit waits for prefab's own SIGTERM shutdown to finish.
func (a *relayApp) Exit(ctx context.Context) {
	a.mu.Lock()
	done := a.serverDone
	a.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			logging.Warnw(a.ctx, "Relay HTTP server did not stop before exit")
		}
	}
	logging.Info(a.ctx, "Shutdown complete")
}

// mintAdmin prints a bootstrap admin token and the config entry for its hash.
func mintAdmin(args []string) {
	fs := flag.NewFlagSet("token", flag.ExitOnError)
	name := fs.String("name", "", "admin name (lowercase slug)")
	_ = fs.Parse(args)
	if !meshrelay.ValidClientName(*name) {
		fatal("token: -name must be a lowercase slug")
	}
	tok, err := meshrelay.MintToken(meshrelay.ClientTokenPrefix)
	if err != nil {
		fatal("token: %v", err)
	}
	fmt.Println()
	fmt.Println("  Bootstrap admin token — shown ONCE, stored nowhere. Keep it on your machine:")
	fmt.Println()
	fmt.Println("    " + tok)
	fmt.Println()
	fmt.Println("  Add this to prefab.yaml under meshRelay.admins (the hash is safe to commit):")
	fmt.Println()
	fmt.Printf("    - name: %s\n      tokenSha256: %q\n", *name, meshrelay.TokenHash(tok))
	fmt.Println()
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "mesh-relay: "+format+"\n", args...)
	os.Exit(1)
}
