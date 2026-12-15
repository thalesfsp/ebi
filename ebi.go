package ebi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/elastic/go-elasticsearch/v8/esutil"
	"github.com/thalesfsp/customerror/v2"
	"github.com/thalesfsp/ho"
	"github.com/thalesfsp/sypl/v2"
	"github.com/thalesfsp/sypl/v2/level"
	"github.com/thalesfsp/sypl/v2/processor"
)

//////
// Const, vars, and types.
//////

// Type of the entity.
const Type = "ebi"

// Operation represents the type of operation to be bulkly performed.
type Operation string

const (
	// Index is the default bulk operation.
	Index = "index"

	// Create documents, failing if it already exists.
	Create = "create"

	// Update is used to update documents. Control upsert behavious with the
	// option.
	Update = "update"

	// Delete is used to delete a documents.
	Delete = "delete"
)

// PauseFunc determines the conditions to pause the indexing process. It
// receives a point-in-time snapshot of the metrics.
type PauseFunc func(metrics *Metrics) bool

// RefreshFunc determines the conditions to refresh the index. A good metric
// for that is the TranslogSize. It receives a point-in-time snapshot of the
// metrics.
type RefreshFunc func(ctx context.Context, metrics *Metrics) bool

// EBI (Elasticsearch Bulk Indexer) is a generic struct that provides efficient
// bulk indexing capabilities for Elasticsearch. It contains an Elasticsearch client
// and logger for performing high-performance bulk operations with built-in monitoring
// and optimization features.
type EBI[T any] struct {
	logger sypl.ISypl

	client *elasticsearch.Client
}

// refreshIndex refreshes the specified Elasticsearch index, freeing up translog space.
// This operation forces a refresh to make recently indexed documents searchable
// and helps manage memory usage during bulk indexing operations.
func (ebi *EBI[T]) refreshIndex(ctx context.Context, indexName string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	res, err := ebi.client.Indices.Refresh(
		ebi.client.Indices.Refresh.WithContext(ctx),
		ebi.client.Indices.Refresh.WithIndex(indexName),
	)
	if err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToRefreshIndex).
			NewFailedToError(customerror.WithError(err))
	}

	defer res.Body.Close()

	if res.IsError() {
		return ErrorCatalog.
			MustGet(ErrFailedToRefreshIndex).
			NewFailedToError(customerror.WithField("response", res.String()))
	}

	// Elasticsearch can return HTTP 200 while one or more shard refreshes
	// failed, so the shard result must be checked independently of the status.
	var refreshResponse struct {
		Shards ShardStats `json:"_shards"`
	}

	if err := json.NewDecoder(res.Body).Decode(&refreshResponse); err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToRefreshIndex).
			NewFailedToError(customerror.WithError(err))
	}

	if refreshResponse.Shards.Failed != 0 {
		return ErrorCatalog.
			MustGet(ErrFailedToRefreshIndex).
			NewFailedToError(
				customerror.WithField("total", refreshResponse.Shards.Total),
				customerror.WithField("successful", refreshResponse.Shards.Successful),
				customerror.WithField("failed", refreshResponse.Shards.Failed),
			)
	}

	return nil
}

// Retrieve the node stats from Elasticsearch.
//
// NOTE: Common metrics: "jvm", "breaker", "indexing_pressure", "indices".
func (ebi *EBI[T]) retrieveNodeStats(ctx context.Context, metrics ...string) (*NodesStats, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	//////
	// Nodes stats.
	//////

	opts := []func(*esapi.NodesStatsRequest){
		ebi.client.Nodes.Stats.WithContext(ctx),
	}

	if len(metrics) > 0 {
		opts = append(opts, ebi.client.Nodes.Stats.WithMetric(metrics...))
	}

	nodesStats, err := ebi.client.Nodes.Stats(opts...)
	if err != nil {
		return nil, ErrorCatalog.
			MustGet(ErrFailedToGetNodeStats).
			NewFailedToError(customerror.WithError(err))
	}

	defer nodesStats.Body.Close()

	// An HTTP error payload (401/403/500...) would happily decode into a
	// zero NodesStats — 0 data nodes, bogus pressure, silently wrong
	// worker counts — so it must be rejected here.
	if nodesStats.IsError() {
		return nil, ErrorCatalog.
			MustGet(ErrFailedToGetNodeStats).
			NewFailedToError(customerror.WithField("response", nodesStats.String()))
	}

	var nodesStatsResp NodesStats
	if err := json.NewDecoder(nodesStats.Body).Decode(&nodesStatsResp); err != nil {
		return nil, ErrorCatalog.
			MustGet(ErrFailedToParseNodeStats).
			NewFailedToError(customerror.WithError(err))
	}

	return &nodesStatsResp, nil
}

// discoverWorkerNodes discovers and counts the number of data nodes in the ES cluster.
// Data nodes are responsible for holding data and performing data-related operations.
// This count is used to calculate the optimal number of workers for bulk indexing.
func (ebi *EBI[T]) discoverWorkerNodes(ctx context.Context) (int, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	ns, err := ebi.retrieveNodeStats(ctx)
	if err != nil {
		return 0, ErrorCatalog.
			MustGet(ErrFailedToDiscoverNodes).
			NewFailedToError(customerror.WithError(err))
	}

	// Count nodes that have the data role: "data" is included in the roles list.
	dataNodes := 0

	for _, node := range ns.Nodes {
		// A null node entry decodes into a nil pointer.
		if node == nil {
			continue
		}

		for _, role := range node.Roles {
			// Data roles include compound names such as data_hot and data_content.
			if strings.Contains(role, "data") {
				dataNodes++

				break
			}
		}
	}

	return dataNodes, nil
}

// bestEffortMetricsSend sends a point-in-time snapshot of metrics to ch
// without ever blocking: metrics are periodic telemetry, so when the
// buffer is full (or nobody is reading) dropping the snapshot is always
// preferable to stalling an indexing worker. Sending a snapshot (not the
// live *Metrics) keeps receivers race-free while writers keep mutating.
func bestEffortMetricsSend(ch chan<- *Metrics, m *Metrics) {
	if ch == nil {
		return
	}

	// A send case's value is evaluated before select picks a branch, so a full
	// buffer would still pay for a snapshot it immediately discards. Checking
	// capacity first keeps the drop path allocation-free.
	//
	// The cap check is load-bearing: an unbuffered channel reports len == cap == 0
	// and must still reach the select, which delivers only if a receiver is
	// already waiting.
	if cap(ch) > 0 && len(ch) == cap(ch) {
		return
	}

	select {
	case ch <- m.GetMetrics():
	default:
	}
}

// asyncErrorSend attempts to send err to errorCh without blocking. It returns
// true when the channel accepts the error immediately and false when the
// channel is nil, full, or unread.
//
// Delivery is best-effort at all times: an error that cannot be delivered
// immediately is dropped.
func asyncErrorSend(errorCh chan<- error, err error) bool {
	if errorCh == nil {
		return false
	}

	select {
	case errorCh <- err:
		return true
	default:
		return false
	}
}

//////
// Exported functionalities.
//////

// BulkCreate indexes documents in Elasticsearch using the Bulk API.
//
// Partial Updates:
//
// Updates are full. For partial updates, `DocAsUpsert` must be `true`.
// Take care on passing a typed struct, fields must have omitempty otherwise will
// empty fields!
//
// WARN: Regarding BulkOptions, use NewBulkOptions to create a new instance.
//
//nolint:gocognit,maintidx,gocyclo
func (ebi *EBI[T]) BulkCreate(
	// Context to be used for the bulk indexing operation.
	ctx context.Context,

	// Documents to be indexed in Elasticsearch.
	docs []T,

	// Bulk options to configure the indexing process.
	opts *BulkOptions[T],
) error {
	//////
	// Validation.
	//////

	// Docs.
	if len(docs) == 0 {
		return ErrorCatalog.
			MustGet(ErrDocumentsRequired).
			NewRequiredError()
	}

	// Options.
	if opts == nil {
		return ErrorCatalog.
			MustGet(ErrInvalidBulkOptions).
			NewInvalidError()
	}

	// Process a private shallow copy: process() applies `default` tags by
	// WRITING into zero fields, and BulkCreate treats the caller's opts as
	// read-only — it may be reused across calls or shared between
	// concurrent calls (see the derived-settings note below).
	optsCopy := *opts
	opts = &optsCopy

	if err := process(opts); err != nil {
		return ErrorCatalog.
			MustGet(ErrInvalidBulkOptions).
			NewInvalidError(customerror.WithError(err))
	}

	// NewBulkOptions rejects empty sample docs, but BulkCreate also
	// accepts caller-constructed struct literals — and the
	// `validate:"required"` tag passes for an empty-but-non-nil
	// json.RawMessage. Guard explicitly: SampleDoc's length is the divisor
	// of the batch-size calculation below (0 => divide-by-zero panic).
	if len(opts.SampleDoc) == 0 {
		return ErrorCatalog.
			MustGet(ErrSampleDocRequired).
			NewRequiredError()
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	//////
	// Metrics initialization.
	//////

	// Initialize metrics.
	metrics, err := NewMetrics()
	if err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToCreateMetrics).
			NewFailedToError(customerror.WithError(err))
	}

	//////
	// Get initial node stats.
	//////

	if err := updateIndexMetrics(ctx, ebi, metrics); err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToUpdateMetrics).
			NewFailedToError(customerror.WithError(err))
	}

	//////
	// Derived settings.
	//
	// NOTE: BulkCreate never writes back to opts: callers reuse the same
	// BulkOptions across calls (HyperparameterOptimization does exactly
	// that) and may share it between concurrent BulkCreate calls, so opts
	// is treated as read-only here — every derived value lives in a local.
	//////

	// Calculate the size of the sample document.
	docSize := len(opts.SampleDoc) // in bytes.

	// Determine the recommended batch size.
	targetBatchSizeBytes := 5 * 1024 * 1024 // Target batch size of 5MB.

	recommendedBatchSize := targetBatchSizeBytes / docSize

	if recommendedBatchSize < 1 {
		recommendedBatchSize = 1
	}

	// FlushBytes: the caller's value; else one caller-batch worth of bytes
	// — so a caller-set BatchSize drives the flush cadence; else the
	// recommendation (~ the 5MB target). The UNROUNDED recommendation is
	// used on purpose: rounding the min-1 clamp up to thousands would turn
	// an oversized sample doc (> target) into a multi-GB flush buffer.
	flushBytes := opts.FlushBytes
	if flushBytes <= 0 {
		if opts.BatchSize > 0 {
			flushBytes = opts.BatchSize * docSize
		} else {
			flushBytes = recommendedBatchSize * docSize
		}
	}

	// Calculate the number of workers based on the JVM heap size.
	numWorkersFn := opts.NumWorkers
	if numWorkersFn == nil {
		numDataNodes, ramPerNodeGB := metrics.getNodeInfo()

		jvmHeapSizeGB := float64(ramPerNodeGB) / 2

		workersPerNode := int(jvmHeapSizeGB / 1)

		if workersPerNode < 1 {
			workersPerNode = 1
		}

		numWorkersFn = NumWorkersManual(numDataNodes * workersPerNode)
	}

	//////
	// Final index name definition.
	//////

	// Modify the index name if a function is provided. The result stays
	// local: writing it back to opts.Index would compound the suffix on
	// every reuse of the same opts.
	indexName := opts.Index

	if opts.IndexNameFunc != nil {
		if name := opts.IndexNameFunc(indexName); name != "" {
			indexName = name
		}
	}

	if indexName == "" {
		return ErrorCatalog.
			MustGet(ErrIndexNameRequired).
			NewRequiredError()
	}

	//////
	// Number of worker nodes determination.
	//////

	ns, err := numWorkersFn()
	if err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToRetrieveNumWorkers).
			NewFailedToError(customerror.WithError(err))
	}

	// esutil maps zero to runtime.NumCPU(), but a negative value reaches its
	// queue allocation unchanged and would panic instead of returning an error.
	if ns < 0 {
		return ErrorCatalog.
			MustGet(ErrFailedToRetrieveNumWorkers).
			NewFailedToError(customerror.WithField("numWorkers", ns))
	}

	//////
	// Internal helpers.
	//////

	// metricsCtx is an INTERNAL context that fires Done() when BulkCreate
	// begins cleanup. This guarantees the metrics goroutine exits cleanly
	// even when the caller's `ctx` never fires Done() — for example when
	// the caller passes context.Background() or a
	// context.WithoutCancel-derived context (proj-ringboost-vendor
	// cleanupCtx).
	//
	// Without this, the goroutine watches only the caller's ctx; once
	// BulkCreate's deferred ticker.Stop() runs, the goroutine is parked
	// in `select { case <-ctx.Done(): ...; case <-ticker.C: ... }` —
	// ticker.C does NOT close on Stop(), it just stops sending — so
	// the goroutine waits forever on a channel that will never deliver.
	// Each BulkCreate call leaks one such goroutine.
	//
	// 2026-05-01 production repro: rotation-stuck watchdog captured 3+
	// orphaned BulkCreate.func3 goroutines (98–609 minutes old, from
	// rotations 9–10 hours earlier). Regression test:
	// TestBulkCreate_NoMetricsGoroutineLeak_AfterReturn.
	metricsCtx, metricsCancel := context.WithCancel(ctx)
	defer metricsCancel()

	metricsDone := make(chan struct{})

	// Helper function to send async errors without blocking document production
	// or an esutil worker when ErrorCh is full or unread.
	asyncErrorHandler := func(err error) {
		_ = asyncErrorSend(opts.ErrorCh, err)
	}

	//////
	// BI Setup.
	//////

	// The ES bulk API accepts "true"/"false"/"wait_for" for refresh; the
	// exported RefreshPolicyImmediate constant is "immediate", so map it.
	refresh := opts.RefreshPolicy
	if refresh == RefreshPolicyImmediate {
		refresh = "true"
	}

	// esutil invokes OnError concurrently from its worker goroutines and may
	// invoke it more than once for the same flush failure. Retaining only the
	// first error preserves the original cause without racing or overwriting it.
	var (
		indexerErrorMu sync.Mutex
		indexerError   error
	)

	// Configure Bulk Indexer (BI).
	bi, err := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{
		Client:        ebi.client,
		Index:         indexName,
		NumWorkers:    ns,
		FlushBytes:    flushBytes,
		FlushInterval: opts.FlushInterval,
		Refresh:       refresh,
		OnFlushStart:  opts.FlushStartFunc,
		OnFlushEnd:    opts.FlushEndFunc,
		OnError: func(_ context.Context, err error) {
			// Cancellation is already returned through BulkCreate's context
			// paths, so treating it or a late transport symptom from an
			// interrupted request as an indexer failure would report it twice.
			if ctx.Err() != nil ||
				errors.Is(err, context.Canceled) ||
				errors.Is(err, context.DeadlineExceeded) {
				return
			}

			indexerErrorMu.Lock()
			if indexerError == nil {
				indexerError = err
			}
			indexerErrorMu.Unlock()

			// Update metrics.
			metrics.IncrementErrorCount()

			// Send this async error to the error channel.
			asyncErrorHandler(
				ErrorCatalog.
					MustGet(ErrIndexerError).
					New(
						customerror.WithError(err),
						customerror.WithTag("esutil.NewBulkIndexer.OnError"),
					),
			)

			// This callback runs on an esutil worker goroutine — it must
			// never block on a slow/absent metrics reader.
			bestEffortMetricsSend(opts.MetricsCh, metrics)
		},
	})
	if err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToCreateBulkIndexer).
			NewFailedToError(
				customerror.WithError(err),
				customerror.WithTag("esutil.NewBulkIndexer"),
			)
	}

	// esutil's Close closes the internal queue channel, so a second Close
	// panics — closeBI makes it idempotent (touched only from this
	// goroutine, no lock needed). The main path closes explicitly BEFORE
	// reading Stats() so failures from the final flush are counted; the
	// deferred call below only covers early-return paths.
	biClosed := false

	closeBI := func() error {
		if biClosed {
			return nil
		}

		biClosed = true

		return bi.Close(ctx)
	}

	defer func() {
		// Stop and join our metrics goroutine before asking esutil to close.
		// Error delivery never blocks worker callbacks.
		metricsCancel()
		<-metricsDone

		// Best-effort close: the main path already closed and consumed
		// the error; here an error is already being returned.
		_ = closeBI()
	}()

	//////
	// Metrics monitoring goroutine.
	//////

	// Start metrics monitoring goroutine. It exits via metricsCtx before
	// BulkCreate finishes cleanup.
	metricsTicker := time.NewTicker(opts.MetricsCheck)

	defer metricsTicker.Stop()

	go func() {
		defer close(metricsDone)

		for {
			select {
			case <-metricsCtx.Done():
				return
			case <-metricsTicker.C:
				// Update ES metrics by updating `metrics`.
				//
				// NOTE: The goroutine's ES calls run under metricsCtx (not
				// the caller's ctx) so metricsCancel can interrupt an
				// in-flight request once BulkCreate returns. Errors caused
				// by that wind-down cancellation are suppressed — they are
				// not indexing failures.
				if err := updateIndexMetrics(metricsCtx, ebi, metrics); err != nil &&
					metricsCtx.Err() == nil {
					// Send this async error to the error channel.
					asyncErrorHandler(
						ErrorCatalog.
							MustGet(ErrFailedToUpdateMetrics).
							NewFailedToError(
								customerror.WithError(err),
								customerror.WithTag("metricsloop.updateIndexMetrics"),
							),
					)
				}

				// Point-in-time snapshot for the user callbacks: handing
				// them the live *Metrics would let their field reads race
				// with the esutil worker callbacks mutating it.
				tickMetrics := metrics.GetMetrics()

				// Determine if we should pause the bulk indexer.
				if opts.PauseFunc != nil {
					if opts.PauseFunc(tickMetrics) {
						// Pause if conditions are met.
						metrics.UpdateStatus(StatusPaused)
					} else {
						// Remove pause if conditions improve.
						metrics.UpdateStatus(StatusRunning)
					}
				}

				// Determine if we should refresh the index.
				if opts.RefreshFunc != nil && opts.RefreshFunc(metricsCtx, tickMetrics) {
					if err := ebi.refreshIndex(metricsCtx, indexName); err != nil &&
						metricsCtx.Err() == nil {
						// Send this async error to the error channel.
						asyncErrorHandler(
							ErrorCatalog.
								MustGet(ErrFailedToRefreshIndex).
								NewFailedToError(
									customerror.WithError(err),
									customerror.WithTag("metricsloop.refreshIndex"),
								),
						)
					}
				}

				// Per-tick metrics delivery. Best-effort and inline —
				// deferring these sends would accumulate one per tick and
				// fire them all at goroutine exit, parking the goroutine
				// forever when nobody reads the channel.
				bestEffortMetricsSend(opts.MetricsCh, metrics)
			}
		}
	}()

	marshalFailedDocs := 0

	// The item callbacks depend only on call-wide state, so one shared pair
	// serves every item without allocating document-specific closures.
	onSuccess := func(_ context.Context, _ esutil.BulkIndexerItem, _ esutil.BulkIndexerResponseItem) {
		// Update metrics.
		metrics.IncreaseDocsSucceeded()

		// This callback runs on an esutil worker goroutine — it
		// must never block on a slow/absent metrics reader.
		bestEffortMetricsSend(opts.MetricsCh, metrics)
	}

	onFailure := func(_ context.Context, bII esutil.BulkIndexerItem, res esutil.BulkIndexerResponseItem, err error) {
		// A cancelled Close can leave esutil's worker briefly alive. Ignore its
		// late per-item transport symptom because BulkCreate already returned
		// the caller's cancellation.
		if ctx.Err() != nil {
			return
		}

		errorOpts := []customerror.Option{
			customerror.WithField("res.Error", res.Error),
			customerror.WithField("bII.DocumentID", bII.DocumentID),
			customerror.WithField("res.DocID", res.DocumentID),
			customerror.WithTag("bi.Add"),
		}

		if err != nil {
			errorOpts = append(errorOpts, customerror.WithError(err))
			errorOpts = append(errorOpts, customerror.WithField("error", err.Error()))
		}

		// Send this async error to the error channel.
		asyncErrorHandler(
			ErrorCatalog.
				MustGet(ErrFailedToIndexDocument).
				NewFailedToError(
					errorOpts...,
				),
		)

		// Update metrics.
		metrics.IncreaseDocsFailed()

		metrics.IncrementErrorCount()

		// This callback runs on an esutil worker goroutine — it
		// must never block on a slow/absent metrics reader.
		bestEffortMetricsSend(opts.MetricsCh, metrics)
	}

	// Bulk insertion.
	//
	// NOTE: This is a parallel, asynchronous, efficient indexing process.
	for _, doc := range docs {
		// Breaks the loop if the context errored by any reason.
		if err := ctx.Err(); err != nil {
			return ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}

		// Only the metrics ticker can pause the indexer, so callers without a
		// pause function avoid even the narrow locked status read.
		if opts.PauseFunc != nil && metrics.getStatus() == StatusPaused {
			pauseTimer := time.NewTimer(opts.PauseDuration)

			select {
			case <-pauseTimer.C:
			case <-ctx.Done():
				pauseTimer.Stop()

				return ErrorCatalog.
					MustGet(ErrContextCancelled).
					NewFailedToError(customerror.WithError(ctx.Err()))
			}
		}

		// Properly marshal the document to JSON according to the operation type.
		var (
			data  []byte
			opErr error
		)

		switch opts.Operation {
		case Index, Create:
			// For index and create operations, we can use the document directly.
			data, opErr = json.Marshal(doc)
		case Update:
			// A typed envelope preserves the stable key order and omission
			// semantics without allocating and sorting a map for every update.
			data, opErr = json.Marshal(struct {
				Doc         T    `json:"doc"`
				DocAsUpsert bool `json:"doc_as_upsert,omitempty"`
			}{Doc: doc, DocAsUpsert: opts.DocAsUpsert})
		case Delete:
			// For delete operations, no body is needed.
			data = nil
		default:
			return ErrorCatalog.
				MustGet(ErrInvalidOperation).
				NewFailedToError(
					customerror.WithField("operation", opts.Operation),
					customerror.WithTag("ebi.BulkCreate"),
				)
		}

		if opErr != nil {
			// Update metrics.
			metrics.IncreaseDocsFailed()
			metrics.IncrementErrorCount()

			// Counted separately: these documents never reach esutil, so its
			// failed-document stat cannot account for them.
			marshalFailedDocs++

			// Send this async error to the error channel.
			asyncErrorHandler(
				ErrorCatalog.
					MustGet(ErrFailedToConvertToJSON).
					NewFailedToError(
						customerror.WithError(opErr),
						customerror.WithTag("json.Marshal"),
					),
			)

			// We don't want to break the loop because of a single document.
			continue
		}

		bII := esutil.BulkIndexerItem{
			Action: opts.Operation, // e.g.: "index", "update", "delete", etc.

			// Document successfully indexed.
			OnSuccess: onSuccess,

			// Document failed to index.
			OnFailure: onFailure,
		}

		// Should allow to specify document ID. If the document ID is not set,
		// it will be generated by Elasticsearch.
		if opts.DocumentIDFunc != nil {
			id := opts.DocumentIDFunc(doc)

			if id != "" {
				bII.DocumentID = id
			}
		}

		// Should allow to specify routing.
		if opts.RoutingFunc != nil {
			routing := opts.RoutingFunc(doc)

			if routing != "" {
				bII.Routing = routing
			}
		}

		// Set body only if we have data (not for delete operations)
		if data != nil {
			bII.Body = bytes.NewReader(data)
		}

		// Actually add the document to the bulk indexer.
		addErr := bi.Add(ctx, bII)

		// Add may enqueue successfully when cancellation and the queue send are
		// both ready, so the context must be rechecked regardless of its result.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(ctxErr))
		}

		if addErr != nil {
			// A cancellation racing the Add surfaces here as esutil's
			// wrapped ctx error; report it uniformly as the cancellation
			// it is, matching the top-of-loop check.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ErrorCatalog.
					MustGet(ErrContextCancelled).
					NewFailedToError(customerror.WithError(ctxErr))
			}

			return ErrorCatalog.
				MustGet(ErrFailedToAddDocumentToBulkIndexer).
				NewFailedToError(
					customerror.WithError(addErr),
					customerror.WithTag("bi.Add"),
				)
		}

		// The document count and its body bytes are one progress event, so they
		// are published under a single metrics lock.
		metrics.AddProcessed(int64(len(data)))

		// Per-document metrics delivery. Best-effort and inline —
		// deferring these sends would accumulate one per document and
		// fire them all (blocking) at return time.
		bestEffortMetricsSend(opts.MetricsCh, metrics)
	}

	// Stop and join our metrics goroutine before asking esutil to close. When
	// ctx is cancelled esutil may return from Close without joining its workers,
	// whose callbacks therefore use only non-blocking channel sends.
	metricsCancel()
	<-metricsDone

	// Flush the remaining buffered documents BEFORE reading the stats: with
	// the default FlushBytes and a small doc set the only flush happens inside
	// Close, so reading Stats first would miss failures from the final flush.
	if err := closeBI(); err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToBulkIndexDocuments).
			NewFailedToError(
				customerror.WithError(err),
				customerror.WithTag("bi.Close"),
			)
	}

	// Final statistics.
	stats := bi.Stats()

	indexerErrorMu.Lock()
	firstIndexerError := indexerError
	indexerErrorMu.Unlock()

	// Marshal failures never enter esutil, so its failed count cannot account
	// for them. Reporting both counters together preserves the full batch loss.
	if stats.NumFailed > 0 || marshalFailedDocs > 0 {
		errorOpts := make([]customerror.Option, 0, 5)

		if stats.NumFailed > 0 {
			errorOpts = append(
				errorOpts,
				customerror.WithField("failedDocs", stats.NumFailed),
				customerror.WithTag("bulkCreate"),
			)
		}

		if marshalFailedDocs > 0 {
			errorOpts = append(
				errorOpts,
				customerror.WithField("marshalFailedDocs", marshalFailedDocs),
				customerror.WithTag("json.Marshal"),
			)
		}

		if firstIndexerError != nil {
			errorOpts = append(errorOpts, customerror.WithError(firstIndexerError))
		}

		return ErrorCatalog.
			MustGet(ErrFailedToBulkIndexDocuments).
			NewFailedToError(errorOpts...)
	}

	// Flush-wide failures such as an undecodable success response never reach
	// per-item callbacks, so esutil's failed-document count remains zero.
	if firstIndexerError != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToBulkIndexDocuments).
			NewFailedToError(
				customerror.WithError(firstIndexerError),
				customerror.WithTag("esutil.NewBulkIndexer.OnError"),
			)
	}

	// Every added item must receive exactly one per-item acknowledgement.
	// A shorter response can otherwise look successful because esutil only
	// counts the items present in the response body.
	if stats.NumAdded != stats.NumFlushed+stats.NumFailed {
		return ErrorCatalog.
			MustGet(ErrFailedToBulkIndexDocuments).
			NewFailedToError(
				customerror.WithField("numAdded", stats.NumAdded),
				customerror.WithField("numFlushed", stats.NumFlushed),
				customerror.WithField("numFailed", stats.NumFailed),
				customerror.WithTag("bulkCreate"),
			)
	}

	ebi.logger.Debuglnf("Stats: %+v", stats)

	// Consumers use the final snapshot to distinguish completed work from an
	// operation that stopped early, so publish the terminal state before send.
	metrics.UpdateStatus(StatusDone)
	bestEffortMetricsSend(opts.MetricsCh, metrics)

	return nil
}

// HyperparameterOptimization runs a hyperparameter optimization using the
// Gaussian Process and Upper Confidence Bound (UCB) as acquisition function.
// It requires exactly two ranges, ordered as batch size then number of workers,
// returns an error if no trial succeeds, and does not modify the caller's options.
//
// NOTE: Regarding BulkOptions, use NewBulkOptions to create a new instance.
func (ebi *EBI[T]) HyperparameterOptimization(
	// Context to be used in the optimization.
	ctx context.Context,

	// Documents to be used in the optimization.
	docs []T,

	// Bulk options to be optimized.
	opts *BulkOptions[T],

	// Optimization configuration.
	optimizationConfig ho.OptimizationConfig,

	// Parameter range to be optimized.
	parameterRange []ho.ParameterRange[int],
) ([]int, error) {
	//////
	// Validation.
	//////

	if opts == nil {
		return nil, ErrorCatalog.
			MustGet(ErrHyperparameterOptimization).
			NewInvalidError(customerror.WithField("options", "must not be nil"))
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	// The benchmark maps params[0] and params[1] to batch size and worker count,
	// so any other number of ranges cannot describe a usable trial.
	if len(parameterRange) != 2 {
		return nil, ErrorCatalog.
			MustGet(ErrHyperparameterOptimization).
			NewInvalidError(customerror.WithField("parameterRanges", len(parameterRange)))
	}

	for i, parameterRange := range parameterRange {
		// Non-positive or inverted ranges would make the generated bulk options
		// invalid or cause ho's inclusive random-range calculation to panic.
		if parameterRange.Min <= 0 || parameterRange.Min > parameterRange.Max {
			return nil, ErrorCatalog.
				MustGet(ErrHyperparameterOptimization).
				NewInvalidError(
					customerror.WithField("parameterRange", i),
					customerror.WithField("min", parameterRange.Min),
					customerror.WithField("max", parameterRange.Max),
				)
		}
	}

	// Trials need private mutable settings while the caller's reusable options
	// remain observably unchanged.
	optsCopy := *opts

	// ho invokes benchmarkFunc sequentially in its sampling and optimization
	// loops, so these trial results do not require synchronization.
	successfulTrials := 0

	var lastFailure error

	// Benchmark function that tests different parameter combinations.
	benchmarkFunc := func(params ...int) error {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				lastFailure = ErrorCatalog.
					MustGet(ErrContextCancelled).
					NewFailedToError(customerror.WithError(err))

				return lastFailure
			}
		}

		// Parameters to be optimized.
		optsCopy.BatchSize = params[0]
		optsCopy.NumWorkers = NumWorkersManual(params[1])

		// We don't care about metrics, just the error, if any
		// must be returned so the Gaussian Process can learn
		// and optimize the hyperparameters.
		if err := ebi.BulkCreate(
			ctx,
			docs,
			&optsCopy,
		); err != nil {
			lastFailure = err

			return err
		}

		successfulTrials++

		return nil
	}

	// Run optimization with chosen configuration.
	optimalSize := ho.OptimizeHyperparameters(
		optimizationConfig,
		benchmarkFunc,
		parameterRange...,
	)

	// ho converts benchmark errors into timing penalties and returns no error,
	// so an all-failed run must be surfaced explicitly to the caller.
	//
	// lastFailure is nil when ho never ran a trial at all — an optimization
	// config with no initial samples and no iterations. There is still no
	// usable result to report, so that case errors too, just without a cause.
	if successfulTrials == 0 {
		errorOpts := []customerror.Option{
			customerror.WithField("successfulTrials", successfulTrials),
		}

		if lastFailure != nil {
			errorOpts = append(errorOpts, customerror.WithError(lastFailure))
		}

		return optimalSize, ErrorCatalog.
			MustGet(ErrHyperparameterOptimization).
			NewFailedToError(errorOpts...)
	}

	return optimalSize, nil
}

//////
// Factory.
//////

// New creates and returns a new EBI (Elasticsearch Bulk Indexer) instance.
// It initializes the Elasticsearch client, tests the connection, and sets up
// logging.
func New[T any](
	ctx context.Context,
	esConfig elasticsearch.Config,
) (*EBI[T], error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	// Create the client.
	client, err := elasticsearch.NewClient(esConfig)
	if err != nil {
		return nil, ErrorCatalog.
			MustGet(ErrFailedToCreateClient).
			NewFailedToError(customerror.WithError(err))
	}

	// Test the connection.
	res, err := client.Ping(client.Ping.WithContext(ctx))
	if err != nil {
		return nil, ErrorCatalog.
			MustGet(ErrFailedToPing).
			NewFailedToError(customerror.WithError(err))
	}

	defer res.Body.Close()

	// A transport-level success can still be an HTTP error (401/403/503):
	// without this check an unreachable-in-practice cluster yields a
	// "working" client.
	if res.IsError() {
		return nil, ErrorCatalog.
			MustGet(ErrFailedToPing).
			NewFailedToError(customerror.WithField("response", res.String()))
	}

	logger := sypl.NewDefault(Type, level.None).SetFastGate(true)
	for _, o := range logger.GetOutputs() {
		o.AddProcessors(processor.Redact())
	}

	return &EBI[T]{
		client: client,

		// Default level prints nothing.
		logger: logger,
	}, nil
}
