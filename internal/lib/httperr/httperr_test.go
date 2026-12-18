package httperr

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	prefaberrors "github.com/dpup/prefab/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The hand-built routes must answer errors in the gateway's envelope, so a
// client needs one parser: {code, codeName, message, details}.
func TestWriteEnvelope(t *testing.T) {
	w := httptest.NewRecorder()
	Write(w, http.StatusBadRequest, codes.InvalidArgument, "bad window")

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body), w.Body.String())
	assert.JSONEq(t, `3`, string(body["code"]))
	assert.JSONEq(t, `"INVALID_ARGUMENT"`, string(body["codeName"]))
	assert.JSONEq(t, `"bad window"`, string(body["message"]))
	assert.JSONEq(t, `[]`, string(body["details"]))
	assert.Len(t, body, 4)
}

// prefab answers server-fault codes with a generic message; Presentable is
// how a message that tells the caller what to do still reaches them, with
// the code (and so the HTTP status) unchanged.
func TestPresentableKeepsItsMessage(t *testing.T) {
	for _, c := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		err := Presentable(c, "retry shortly")
		st := prefaberrors.ClientStatus(err)
		assert.Equal(t, c, st.Code())
		assert.Equal(t, "retry shortly", st.Message())
		assert.Equal(t, c, status.Code(err), "callers that switch on the gRPC code still see it")
	}
	// The contrast: the same thing said with a bare status loses its text.
	bare := status.Error(codes.Unavailable, "retry shortly")
	assert.NotEqual(t, "retry shortly", prefaberrors.ClientStatus(bare).Message())
}

// A bare status.Error with one of these codes compiles and looks right, and
// its message never reaches a client. Keep them out of the handlers.
func TestNoBareServerFaultStatusWithAMessage(t *testing.T) {
	bare := regexp.MustCompile(`status\.Errorf?\(codes\.(Unavailable|DeadlineExceeded),`)
	root := filepath.Join("..", "..", "..")
	var found []string
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for i, line := range strings.Split(string(src), "\n") {
				if bare.MatchString(line) {
					found = append(found, fmt.Sprintf("%s:%d", path, i+1))
				}
			}
			return nil
		})
		require.NoError(t, err)
	}
	assert.Empty(t, found, "use httperr.Presentable so the message reaches the client")
}
