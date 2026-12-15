package ebi

import (
	"context"
	"math"
	"strings"

	"github.com/thalesfsp/configurer/util"
	"github.com/thalesfsp/customerror/v2"
)

//////
// Update metrics process.
//////

// nodeMemoryPressureFactors returns the memory-pressure points contributed
// by a single node and the factor weight they were computed against: JVM
// heap usage (40), parent circuit breaker (30), and indexing pressure
// memory (30).
//
// NOTE: Elasticsearch omits whole stats sections depending on node role,
// version and the requested metric filter, so every pointer here can
// legitimately be nil and every limit can legitimately be 0. Each factor is
// guarded individually: a partially-populated node contributes only the
// factors it has (the caller's totalFactors accumulator normalizes
// accordingly), and zero limits are skipped because dividing by them
// poisons every pressure number with +Inf/NaN.
func nodeMemoryPressureFactors(node *NodeDetails) (float64, float64) {
	var points, factors float64

	if node.JVM != nil && node.JVM.Mem != nil {
		// JVM heap contributes 40% of the memory pressure.
		points += float64(node.JVM.Mem.HeapUsedPercent) * 0.4
		factors += 40
	}

	if node.Breakers != nil && node.Breakers.Parent != nil &&
		node.Breakers.Parent.LimitSizeInBytes > 0 {
		// Circuit breaker contributes 30% of the memory pressure.
		breakerPressure := float64(node.Breakers.Parent.EstimatedSizeInBytes) /
			float64(node.Breakers.Parent.LimitSizeInBytes) * 100
		points += breakerPressure * 0.3
		factors += 30
	}

	// Indexing pressure memory contributes 30% of the memory pressure.
	if node.IndexingPressure != nil && node.IndexingPressure.Memory != nil {
		if pressure := node.IndexingPressure.Memory; pressure.Current != nil &&
			pressure.LimitInBytes > 0 {
			currentPressure := float64(pressure.Current.AllInBytes) /
				float64(pressure.LimitInBytes) * 100
			points += currentPressure * 0.3
			factors += 30
		}
	}

	return points, factors
}

// nodeWritePressureFactors returns the write-pressure points contributed by
// a single node and the factor weight they were computed against: write
// load (50), merge time (30), and throttling (20). Same partial-population
// contract as nodeMemoryPressureFactors.
func nodeWritePressureFactors(node *NodeDetails) (float64, float64) {
	if node.Indices == nil {
		return 0, 0
	}

	var points, factors float64

	if node.Indices.Indexing != nil && node.Indices.Indexing.WriteLoad > 0 {
		// Write load contributes 50% of the write pressure. Normalize the
		// write load (assume that >1 is 100% pressure).
		writePressure := math.Min(node.Indices.Indexing.WriteLoad*100, 100)

		points += writePressure * 0.5
		factors += 50
	}

	// Merge status contributes 30% of the write pressure. It needs the JVM
	// uptime as the denominator, so the factor is skipped when the JVM
	// section is missing or uptime is 0 (div by zero -> +Inf).
	if merges := node.Indices.Merges; merges != nil && merges.TotalTimeInMillis > 0 &&
		node.JVM != nil && node.JVM.UptimeInMillis > 0 {
		// If spending more than 10% of the time in merges, consider pressure.
		mergePressure := math.Min(
			float64(merges.TotalTimeInMillis)/
				float64(node.JVM.UptimeInMillis)*1000, 100,
		)

		points += mergePressure * 0.3
		factors += 30
	}

	// Throttle status contributes 20% of the write pressure.
	if node.Indices.Indexing != nil && node.Indices.Indexing.IsThrottled {
		points += 100 * 0.2
		factors += 20
	}

	return points, factors
}

// calculateSystemPressure calculates the system pressure based on the provided
// node stats. This implementation creates three main metrics:
//
// Overall Pressure (OverallPressure):
//
// - Scale: 0-100%
// - Composition: 60% memory pressure + 40% write pressure
//
// Memory Pressure (MemoryPressure):
//
// - Scale: 0-100%
// - Composition: 40% JVM heap usage, 30% circuit breaker status, 30% memory
// pressure during indexing.
//
// Write Pressure (WritePressure):
//
// Scale: 0-100%
// Based on: 50% write load, 30% merge pressure, 20% throttling status.
func calculateSystemPressure(
	metrics *Metrics,
	nodeStats NodesStats,
) {
	var (
		memoryPressurePoints float64
		totalMemoryFactors   float64

		writePressurePoints float64
		totalWriteFactors   float64

		memoryPressure  float64
		writePressure   float64
		overallPressure float64
	)

	var (
		dataNodes  int64
		totalRAMGB int64
	)

	// Accumulate each node's memory and write pressure factors (see the
	// nodeMemoryPressureFactors/nodeWritePressureFactors contracts for how
	// partially-populated nodes are handled).
	for _, node := range nodeStats.Nodes {
		// A null node entry decodes into a nil pointer.
		if node == nil {
			continue
		}

		//////
		// Data nodes and total RAM.
		//////

		isDataNode := false

		for _, role := range node.Roles {
			if strings.Contains(role, "data") {
				isDataNode = true

				break
			}
		}

		if isDataNode {
			dataNodes++

			// RAM is derived from the JVM heap; a node reporting no JVM
			// section still counts as a data node, it just contributes 0.
			if node.JVM != nil && node.JVM.Mem != nil {
				totalRAMGB += node.JVM.Mem.HeapMaxInBytes / 1024 / 1024 / 1024
			}
		}

		memoryPoints, memoryFactors := nodeMemoryPressureFactors(node)
		memoryPressurePoints += memoryPoints
		totalMemoryFactors += memoryFactors

		writePoints, writeFactors := nodeWritePressureFactors(node)
		writePressurePoints += writePoints
		totalWriteFactors += writeFactors
	}

	// Normalize the memory pressure.
	if totalMemoryFactors > 0 {
		memoryPressure = memoryPressurePoints / totalMemoryFactors * 100
	}

	// Normalize the write pressure.
	if totalWriteFactors > 0 {
		writePressure = writePressurePoints / totalWriteFactors * 100
	}

	// Overall Pressure is the composition of memory (60%) and write (40%).
	overallPressure = (memoryPressure * 0.6) + (writePressure * 0.4)

	// Calculate average RAM per node.
	ramPerNodeGB := 0

	if dataNodes > 0 {
		ramPerNodeGB = int(totalRAMGB / dataNodes)
	}

	// Update metrics.
	metrics.updateComputed(
		memoryPressure,
		writePressure,
		overallPressure,
		int(dataNodes),
		ramPerNodeGB,
	)
}

// updateIndexMetrics fetches node stats from Elasticsearch and
// updates the provided IndexMetrics struct.
func updateIndexMetrics[T any](
	ctx context.Context,
	ebi *EBI[T],
	metrics *Metrics,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ErrorCatalog.
				MustGet(ErrContextCancelled).
				NewFailedToError(customerror.WithError(err))
		}
	}

	//////
	// Nodes stats.
	//////

	ns, err := ebi.retrieveNodeStats(ctx, "jvm", "breaker", "indexing_pressure", "indices")
	if err != nil {
		return ErrorCatalog.
			MustGet(ErrFailedToUpdateMetrics).
			NewFailedToError(customerror.WithError(err))
	}

	// Calculate, and update system pressure metrics.
	calculateSystemPressure(metrics, *ns)

	// Nodes stats. Written through the locked setter — GetMetrics readers
	// run on other goroutines.
	metrics.UpdateNodeStats(ns)

	return nil
}

//////
// Bulk options process.
//////

// Process `v`:
// - Set default values using the `default` field tag.
// - Set values from environment variables using the `env` field tag.
// - Validating the values using the `validate` field tag.
//
// Order of operations:
// 1. Set default values
// 2. Set values from environment variables
// 3. Validate values
//
// NOTE: `v` must be a pointer to a struct.
// NOTE: It only sets default values for fields that are not set.
// NOTE: It'll set the value from env vars even if it's not empty (precedence).
//
// NOTE: Like the built-in `json` tag, it'll ignore the field if it isn't
// exported, and if tag is set to `-`.
func process(v any) error {
	return util.Process(v)
}

// HandleChannel is a generic function to handle a channel with a callback
// function.
//
// The error send on errorCh is guarded by a select on ctx.Done() and doneCh
// so the worker does not deadlock if the error-reader goroutine has already
// exited (e.g. on context cancellation). If errorCh is nil, errors from
// cbFunc are silently dropped rather than panicking or blocking forever on
// a send-to-nil-channel.
func HandleChannel[T any](
	ctx context.Context,
	workCh chan T,
	errorCh chan error,
	doneCh chan struct{},
	cbFunc func(t T) error,
) {
	for {
		// Prioritize cancellation/done signals over buffered work items so a
		// pre-canceled ctx or closed doneCh exits deterministically.
		if ctx != nil {
			if ctx.Err() != nil {
				return
			}
		}

		select {
		case <-doneCh:
			return
		default:
		}

		select {
		case t, ok := <-workCh:
			if !ok {
				return
			}

			if cbFunc != nil {
				if err := cbFunc(t); err != nil {
					// Silently drop if no error channel is configured.
					// Matches the guard in asyncErrorSend and prevents a
					// send-to-nil-channel hang.
					if errorCh == nil {
						continue
					}

					// Guard the error send so a cancelled context or a
					// closed doneCh unblocks us if the reader is gone.
					select {
					case errorCh <- err:
					case <-ctx.Done():
						return
					case <-doneCh:
						return
					}
				}
			}
		case <-ctx.Done(): // Stop loop if context is done
			return
		case <-doneCh: // Stop loop if done signal is received
			return
		}
	}
}
