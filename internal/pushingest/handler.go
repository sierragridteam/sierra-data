package pushingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/dpup/prefab/logging"
	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc/codes"

	"github.com/sierragridteam/sierra-data/internal/lib/httperr"
	"github.com/sierragridteam/sierra-data/internal/meshheard"
)

// streamHandler consumes one validated request body for one stream. Adding a
// stream is adding an entry to the map in dispatch — routing, auth, rate
// limiting, size limits and health are already done by the time it is called.
//
// It takes the request's context because a handler may do I/O: the mesh stream
// only touches an in-memory buffer, but burn.line stages its reading in the
// store (see ingestBurn for why that one must survive a restart).
type streamHandler func(ctx context.Context, rep *reporter, body []byte, maxItems int) (accepted int, warnings []string, err error)

func (r *Registry) dispatch(stream string) (streamHandler, bool) {
	switch stream {
	case MeshStream:
		return r.ingestMesh, true
	case MeshPacketStream:
		return r.ingestPackets, true
	case BurnStream:
		// Always dispatched, even with no store wired: KnownStreams promises that
		// every listed stream routes, so a reporter granted one never collects a
		// confusing 404. An unconfigured deployment gets ingestBurn's explicit
		// error instead, which says what is actually wrong.
		return r.ingestBurn, true
	case MeshHeardStream:
		// Dispatched without a store too, like burn.line: see ingestHeard.
		return r.ingestHeard, true
	case MeshCheckStream:
		return r.ingestCheck, true
	default:
		return nil, false
	}
}

// KnownStreams lists every stream the handler accepts, so a reporter can be
// authorized for one without guessing at the spelling. `make ingest-token`
// validates against this, which is why it is exported: a reporter granted a
// stream that does not dispatch would authenticate cleanly and then collect
// 404s, and the config is the wrong place to discover that.
//
// TestKnownStreamsAllDispatch keeps this honest.
func KnownStreams() []string {
	return []string{MeshStream, MeshPacketStream, BurnStream, MeshHeardStream, MeshCheckStream}
}

// ingestResponse is the 202 body. camelCase, like the rest of /api/v1.
type ingestResponse struct {
	ReporterID string   `json:"reporterId"`
	Stream     string   `json:"stream"`
	Accepted   int      `json:"accepted"`
	Warnings   []string `json:"warnings,omitempty"`
	ReceivedAt string   `json:"receivedAt"`
}

// IngestPath is the route pattern the ingest endpoint is mounted at.
const IngestPath = "/api/v1/ingest/{stream}"

// mountedMethods are the methods routed to ServeStream. Only POST does
// anything; the rest are mounted so ServeStream can answer them with a real
// 405 + Allow: POST. Left unmounted, the gateway answers a path match with the
// wrong method as 501 UNIMPLEMENTED, which reads as "no such endpoint".
var mountedMethods = []string{
	http.MethodPost, http.MethodGet, http.MethodHead,
	http.MethodPut, http.MethodPatch, http.MethodDelete,
}

// Mount registers the ingest endpoint on the gateway mux. wrap, when non-nil,
// wraps the handler (cmd/server passes the handoff admission gate).
func (r *Registry) Mount(mux *runtime.ServeMux, wrap func(runtime.HandlerFunc) runtime.HandlerFunc) error {
	h := runtime.HandlerFunc(func(w http.ResponseWriter, req *http.Request, pp map[string]string) {
		r.ServeStream(w, req, pp["stream"])
	})
	if wrap != nil {
		h = wrap(h)
	}
	for _, m := range mountedMethods {
		if err := mux.HandlePath(m, IngestPath, h); err != nil {
			return fmt.Errorf("pushingest: mounting %s %s: %w", m, IngestPath, err)
		}
	}
	return nil
}

// ServeStream handles POST /api/v1/ingest/{stream}. The stream comes from the
// router; everything else is derived from the request.
//
// Ordering is deliberate: method, then auth, then authorization, then rate
// limit, then size, then parse. Nothing about the request body is examined
// before the caller is known, so an unauthenticated client cannot make the
// server do work.
func (r *Registry) ServeStream(w http.ResponseWriter, req *http.Request, stream string) {
	ctx := logging.EnsureLogger(req.Context())

	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeStatus(w, http.StatusMethodNotAllowed, codes.Unimplemented,
			fmt.Sprintf("method %s not allowed: the ingest endpoint accepts POST only", req.Method))
		return
	}

	rep, ok := r.authenticate(bearerToken(req))
	if !ok {
		// No detail, ever: not whether the reporter exists, not which part was
		// wrong. The client already knows what it sent.
		w.Header().Set("WWW-Authenticate", `Bearer realm="grid-ingest"`)
		writeStatus(w, http.StatusUnauthorized, codes.Unauthenticated, "unauthorized")
		return
	}

	handler, known := r.dispatch(stream)
	if !known {
		writeStatus(w, http.StatusNotFound, codes.NotFound, fmt.Sprintf("unknown stream %q", stream))
		return
	}
	if !rep.streams[stream] {
		// 403, not 404: the credential is good, the grant is not. Saying so lets
		// an operator debug a config mistake without guessing.
		writeStatus(w, http.StatusForbidden, codes.PermissionDenied,
			fmt.Sprintf("reporter is not authorized for stream %q", stream))
		return
	}

	// ?preflight=true stops here: the credential and the grant are good. A
	// client checks this BEFORE doing expensive work to produce a report (the
	// burn-line reader places paid phone calls), so a bad token or a server
	// outage fails for free. It records nothing — not an attempt, not an
	// acceptance — so it can never move the rate-limit window or paint a
	// reporter healthy, and it reveals nothing the caller's token did not.
	if req.URL.Query().Get("preflight") == "true" {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	now := r.now()
	r.mu.Lock()
	switch stream {
	case MeshHeardStream:
		rep.heardHealth.LastAttemptAt = now
	case MeshCheckStream:
		// Neither: the reporter's row describes its telemetry, and the
		// heard stream's health its own posts. A refused check report is
		// in this server's log and the relay's.
	default:
		rep.lastAttemptAt = now
	}
	// Rate limit against the last ACCEPTED report ON THIS STREAM, not the last
	// attempt: limiting on attempts would let a client that is being rejected
	// lock itself out indefinitely, since every retry would push the window
	// forward. Per stream, because one reporter may run a telemetry monitor and
	// a packet forwarder as two processes on two cadences.
	minInterval := rep.cfg.MinIntervalOrDefault()
	if stream == MeshHeardStream {
		minInterval = min(minInterval, meshheard.MinInterval)
	}
	last := rep.lastAcceptedByStream[stream]
	tooSoon := !last.IsZero() && now.Sub(last) < minInterval
	retryAfter := time.Duration(0)
	if tooSoon {
		retryAfter = minInterval - now.Sub(last)
	}
	r.mu.Unlock()

	if tooSoon {
		w.Header().Set("Retry-After", fmt.Sprintf("%d", int(retryAfter.Seconds())+1))
		writeStatus(w, http.StatusTooManyRequests, codes.ResourceExhausted,
			fmt.Sprintf("reporting faster than the configured minimum interval of %s", minInterval))
		return
	}

	maxBody := r.cfg.MaxBodyBytesOrDefault()
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, maxBody))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			r.recordFailure(rep, stream, "body too large")
			writeStatus(w, http.StatusRequestEntityTooLarge, codes.InvalidArgument,
				fmt.Sprintf("body exceeds %d bytes", maxBody))
			return
		}
		r.recordFailure(rep, stream, "read error")
		writeStatus(w, http.StatusBadRequest, codes.InvalidArgument, "could not read request body")
		return
	}

	accepted, warnings, err := handler(ctx, rep, body, r.cfg.MaxItemsOrDefault())
	if err != nil {
		r.recordFailure(rep, stream, err.Error())
		var unavailable unavailableError
		if errors.As(err, &unavailable) {
			// Our failure, not the report's: the reporter keeps it and
			// sends it again.
			logging.Errorw(ctx, "Push ingest: could not take a report",
				"reporter", rep.cfg.ID, "stream", stream, "error", err)
			w.Header().Set("Retry-After", "30")
			writeStatus(w, http.StatusServiceUnavailable, codes.Unavailable, "the report could not be stored; send it again")
			return
		}
		logging.Warnw(ctx, "Push ingest: rejected report",
			"reporter", rep.cfg.ID, "stream", stream, "error", err)
		var tooLarge tooLargeError
		if errors.As(err, &tooLarge) {
			writeStatus(w, http.StatusRequestEntityTooLarge, codes.InvalidArgument, err.Error())
			return
		}
		writeStatus(w, http.StatusBadRequest, codes.InvalidArgument, err.Error())
		return
	}

	logging.Infow(ctx, "Push ingest: accepted report",
		"reporter", rep.cfg.ID, "stream", stream,
		"accepted", accepted, "warnings", len(warnings), "bytes", len(body))

	// 202, not 200. For the mesh streams the report has been accepted and
	// validated but is not yet in the store: the scheduler's next tick merges
	// it, and 200 would claim a durability they do not provide. burn.line
	// and mesh.heard have staged their rows by now (their handlers fail the
	// request otherwise); what is still to come for them is the processing
	// that turns the rows into something served.
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(ingestResponse{
		ReporterID: rep.cfg.ID,
		Stream:     stream,
		Accepted:   accepted,
		Warnings:   warnings,
		ReceivedAt: now.UTC().Format(time.RFC3339),
	})
}

// ServeHTTP lets the registry be mounted as a plain handler under a prefix,
// taking the stream from the final path segment. The gateway mount uses
// ServeStream with the router's own path parameter.
func (r *Registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := strings.TrimSuffix(req.URL.Path, "/")
	stream := path[strings.LastIndex(path, "/")+1:]
	r.ServeStream(w, req, stream)
}

// recordFailure notes a rejected report on the reporter's health. It does NOT
// touch lastAcceptedAt, so a stream of malformed reports still ages the reporter
// into STALE — a monitor that is posting garbage is not a healthy monitor, and
// /api/v1/sources should say so rather than showing a green light because
// packets are arriving.
//
// A mesh.heard failure is kept with that stream (HeardHealth): the
// reporter's row describes its telemetry, and "report could not be stored"
// from this stream on that row would send an operator to the wrong place.
func (r *Registry) recordFailure(rep *reporter, stream, msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if stream == MeshHeardStream {
		h := &rep.heardHealth
		h.LastError, h.LastErrorAt = msg, r.now()
		if h.FailingSince.IsZero() {
			h.FailingSince = h.LastErrorAt
		}
		h.Failures++
		return
	}
	if stream == MeshCheckStream {
		return
	}
	rep.lastError = msg
}

// bearerToken extracts the credential from the Authorization header.
func bearerToken(req *http.Request) string {
	h := req.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(h[len(prefix):])
}

// decodeJSON strictly decodes a body. DisallowUnknownFields is deliberately NOT
// set: a monitor adding a field to its own document must not start failing
// against an older server, and ignoring what we do not understand is the only
// version-skew policy that survives an operator upgrading their Pi before we
// upgrade the Grid. Trailing content IS rejected, because two JSON documents in
// one body means the client is confused about what it sent.
func decodeJSON[T any](body []byte) (T, error) {
	var out T
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&out); err != nil {
		return out, fmt.Errorf("malformed JSON: %w", err)
	}
	if dec.More() {
		return out, errors.New("malformed JSON: trailing content after the document")
	}
	return out, nil
}

// writeStatus emits the /api/v1 error envelope ({code, codeName, message,
// details}), the same shape as the gateway routes, so a client needs one error
// parser for the whole surface.
func writeStatus(w http.ResponseWriter, httpCode int, code codes.Code, msg string) {
	httperr.Write(w, httpCode, code, msg)
}
