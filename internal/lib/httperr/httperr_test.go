package httperr

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
	for _, c := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Internal} {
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

// A message given with a server-fault code compiles, looks right, and never
// reaches a client. This finds the direct forms in this repository's
// handlers: a call to status.Error, status.Errorf, status.New or prefab's
// errors.NewC / errors.Codef that names such a code. It cannot see a code
// passed in a variable, a plain Go error, or a dependency; the rule itself is
// in AGENTS.md ("Errors a client reads").
func TestNoMessageWithABareServerFaultCode(t *testing.T) {
	serverFault := map[string]bool{"Unavailable": true, "DeadlineExceeded": true, "Internal": true, "Unknown": true, "DataLoss": true}
	constructors := map[string]bool{"status.Error": true, "status.Errorf": true, "status.New": true, "status.Newf": true, "errors.NewC": true, "errors.Codef": true}
	// The one message that is already the generic one.
	generic := `"internal error"`
	root := filepath.Join("..", "..", "..")
	var found []string
	for _, dir := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				fn, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, ok := fn.X.(*ast.Ident)
				if !ok || !constructors[pkg.Name+"."+fn.Sel.Name] {
					return true
				}
				fault, isGeneric := false, false
				for _, arg := range call.Args {
					if sel, ok := arg.(*ast.SelectorExpr); ok {
						if x, ok := sel.X.(*ast.Ident); ok && x.Name == "codes" && serverFault[sel.Sel.Name] {
							fault = true
						}
					}
					if lit, ok := arg.(*ast.BasicLit); ok && lit.Value == generic {
						isGeneric = true
					}
				}
				if fault && !isGeneric {
					found = append(found, fset.Position(call.Pos()).String())
				}
				return true
			})
			return nil
		})
		require.NoError(t, err)
	}
	assert.Empty(t, found, "the client gets a generic message instead of this one: use httperr.Presentable")
}
