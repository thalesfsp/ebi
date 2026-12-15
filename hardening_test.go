package ebi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thalesfsp/customerror/v2"
	"github.com/thalesfsp/ho"
	"github.com/thalesfsp/sypl/v2"
	"github.com/thalesfsp/sypl/v2/fields"
	"github.com/thalesfsp/sypl/v2/level"
	"github.com/thalesfsp/sypl/v2/output"
)

type hardeningDoc struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func newHardeningFakeES(t *testing.T, hits *atomic.Int32) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}

		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/":
			w.WriteHeader(http.StatusOK)
		case strings.HasPrefix(r.URL.Path, "/_nodes"):
			_, _ = w.Write([]byte(`{"_nodes":{"total":1,"successful":1,"failed":0},"cluster_name":"test","nodes":{"n1":{"name":"n1","roles":["data"]}}}`))
		case strings.HasSuffix(r.URL.Path, "/_refresh"):
			_, _ = w.Write([]byte(`{"_shards":{"total":1,"successful":1,"failed":0}}`))
		case strings.HasSuffix(r.URL.Path, "/_bulk"):
			_, _ = w.Write([]byte(`{"took":1,"errors":false,"items":[{"index":{"_index":"idx","_id":"1","status":201}}]}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)

	return srv
}

func TestNew_CtxErrEntryCheck(t *testing.T) {
	var hits atomic.Int32
	srv := newHardeningFakeES(t, &hits)

	// Negative: pre-canceled ctx fails before creating/pinging ES client.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	client, err := New[*hardeningDoc](canceledCtx, elasticsearch.Config{Addresses: []string{srv.URL}})
	require.Error(t, err)
	assert.Nil(t, client)
	assert.True(t, customerror.IsErrorCode(err, ErrContextCancelled))
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(0), hits.Load(), "New must not dial ES when ctx is pre-canceled")

	// Positive: active ctx succeeds and enables FastGate + Redact on EBI logger.
	okClient, err := New[*hardeningDoc](t.Context(), elasticsearch.Config{Addresses: []string{srv.URL}})
	require.NoError(t, err)
	require.NotNil(t, okClient)
	assert.Equal(t, int32(1), hits.Load())

	sLogger, ok := okClient.logger.(*sypl.Sypl)
	require.True(t, ok)
	assert.True(t, sLogger.FastGateEnabled(), "EBI logger must enable sypl fast gate")

	outputs := sLogger.GetOutputs()
	require.NotEmpty(t, outputs)

	procs := outputs[0].GetProcessors()
	var hasRedact bool

	for _, p := range procs {
		if p.GetName() == "Redact" {
			hasRedact = true

			break
		}
	}

	assert.True(t, hasRedact, "EBI logger outputs must include processor.Redact")

	t.Setenv("SYPL_LEVEL", "")
	t.Setenv("SYPL_FILTER", "")

	rec, recOut := output.Recorder(level.Debug, procs...)
	testLog := sypl.New("ebi-redact-check", recOut)
	testLog.PrintlnWithOptions(
		level.Debug,
		"Authorization: Bearer ebi_secret_token password=ebi_pw",
		sypl.WithFields(fields.Fields{
			"api_key": "sk-ebi-secret",
			"stats":   "ok",
		}),
	)

	records := rec.Messages()
	require.Len(t, records, 1)
	assert.NotContains(t, records[0].ProcessedContent, "ebi_secret_token")
	assert.NotContains(t, records[0].ProcessedContent, "ebi_pw")
	assert.NotContains(t, records[0].ProcessedContent, "sk-ebi-secret")
	assert.Equal(t, "ok", records[0].Fields["stats"])
}

func TestBulkCreateAndHPO_CtxErrEntryCheck(t *testing.T) {
	var hits atomic.Int32
	srv := newHardeningFakeES(t, &hits)

	e, err := New[*hardeningDoc](t.Context(), elasticsearch.Config{Addresses: []string{srv.URL}})
	require.NoError(t, err)

	hits.Store(0)

	docs := []*hardeningDoc{{ID: "1", Name: "alpha"}}
	sample, err := json.Marshal(docs[0])
	require.NoError(t, err)

	opts, err := NewBulkOptions[*hardeningDoc](
		"hardening-idx",
		sample,
		WithDocumentIDFunc(func(d *hardeningDoc) string { return d.ID }),
		WithNumWorkers[*hardeningDoc](NumWorkersManual(1)),
	)
	require.NoError(t, err)

	// Negative: pre-canceled BulkCreate returns ErrContextCancelled with 0 ES calls.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	err = e.BulkCreate(canceledCtx, docs, opts)
	require.Error(t, err)
	assert.True(t, customerror.IsErrorCode(err, ErrContextCancelled))
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(0), hits.Load())

	// Negative: pre-canceled HyperparameterOptimization fails fast with 0 trials.
	_, err = e.HyperparameterOptimization(
		canceledCtx,
		docs,
		opts,
		ho.DefaultConfig(),
		[]ho.ParameterRange[int]{
			{Min: 1, Max: 2},
			{Min: 1, Max: 2},
		},
	)
	require.Error(t, err)
	assert.True(t, customerror.IsErrorCode(err, ErrContextCancelled))
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(0), hits.Load())

	// Verify customerror/v2 v2.3.0 slog.LogValuer behavior on returned error.
	cErr, ok := customerror.To(err)
	require.True(t, ok)
	assert.Equal(t, slog.KindGroup, cErr.LogValue().Kind())

	// Positive: live ctx BulkCreate succeeds.
	err = e.BulkCreate(t.Context(), docs, opts)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, hits.Load(), int32(1))
}

func TestHandleChannel_CancellationPriority(t *testing.T) {
	// Negative: pre-canceled ctx with buffered items must process 0 items deterministically.
	for range 50 {
		workCh := make(chan int, 4)
		for i := range 4 {
			workCh <- i
		}

		doneCh := make(chan struct{})
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		var processed atomic.Int32

		HandleChannel(canceledCtx, workCh, nil, doneCh, func(int) error {
			processed.Add(1)

			return nil
		})

		assert.Equal(t, int32(0), processed.Load(), "pre-canceled ctx must not process buffered workCh items")
	}

	// Negative: pre-closed doneCh with buffered items must process 0 items deterministically.
	for range 50 {
		workCh := make(chan int, 4)
		for i := range 4 {
			workCh <- i
		}

		doneCh := make(chan struct{})
		close(doneCh)

		var processed atomic.Int32

		HandleChannel(t.Context(), workCh, nil, doneCh, func(int) error {
			processed.Add(1)

			return nil
		})

		assert.Equal(t, int32(0), processed.Load(), "closed doneCh must not process buffered workCh items")
	}

	// Positive: active ctx processes all buffered items before workCh closes.
	workCh := make(chan int, 3)
	workCh <- 10
	workCh <- 20
	workCh <- 30
	close(workCh)

	doneCh := make(chan struct{})
	errCh := make(chan error, 1)

	var sum atomic.Int32

	HandleChannel(t.Context(), workCh, errCh, doneCh, func(v int) error {
		if v == 20 {
			return errors.New("twenty")
		}

		sum.Add(int32(v))

		return nil
	})

	assert.Equal(t, int32(40), sum.Load())

	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("expected error from HandleChannel")
	}
}
