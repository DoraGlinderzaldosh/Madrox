package utils

import (
	"encoding/csv"
	"fmt"
	"io"
	"math/rand"
	"os"
	"runtime"
	"sync"
)


type WorkerFile struct {
	File  *os.File
	Mu    sync.Mutex
	Count uint64
}


func (w *WorkerFile) Close() error {
	return w.File.Close()
}


func availableRAMBytes() uint64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	available := ms.Sys - ms.HeapInuse
	budget := uint64(float64(available) * 0.60)

	const minBudget = 64 * 1024 * 1024  
	const maxBudget = 2048 * 1024 * 1024

	if budget < minBudget {
		budget = minBudget
	}
	if budget > maxBudget {
		budget = maxBudget
	}
	return budget
}

func batchSizeFromRAM(avgRowBytes uint64) int {
	if avgRowBytes == 0 {
		avgRowBytes = 256
	}
	budget := availableRAMBytes()
	size := budget / avgRowBytes
	if size < 100 {
		size = 100
	}
	if size > 1_000_000 {
		size = 1_000_000
	}
	return int(size)
}


func randomBitmask(M uint64) uint64 {
	mask := rand.Uint64()
	// Keep only the lower M bits
	if M < 64 {
		mask &= (1 << M) - 1
	}
	if mask == 0 {
		// Ensure at least one worker is selected
		mask = 1 << (rand.Uint64() % M)
	}
	return mask
}

// setWorkers returns the indices of workers whose bit is set in mask.
func setWorkers(mask uint64, M uint64) []uint64 {
	var workers []uint64
	for i := uint64(0); i < M; i++ {
		if mask&(1<<i) != 0 {
			workers = append(workers, i)
		}
	}
	return workers
}

// distributeRows writes rows to the selected workers in round-robin order.
// Each write is mutex-guarded so concurrent goroutines don't interleave lines.
func distributeRows(rows [][]string, workers []*WorkerFile, selected []uint64) error {
	if len(selected) == 0 {
		return nil
	}
	rr := 0
	for _, row := range rows {
		idx := selected[rr%len(selected)]
		w := workers[idx]

		w.Mu.Lock()
		writer := csv.NewWriter(w.File)
		if err := writer.Write(row); err != nil {
			w.Mu.Unlock()
			return fmt.Errorf("writing to worker %d: %w", idx, err)
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			w.Mu.Unlock()
			return fmt.Errorf("flushing worker %d: %w", idx, err)
		}
		w.Mu.Unlock()

		w.Count++
		rr++
	}
	return nil
}

func ConvertIID(csvFiles []*os.File, M uint64) ([]*WorkerFile, error) {
	if M == 0 {
		return nil, fmt.Errorf("M must be at least 1")
	}
	if len(csvFiles) == 0 {
		return nil, fmt.Errorf("no csv files provided")
	}

	// Create M worker output files in a temp directory
	tmpDir, err := os.MkdirTemp("", "iid_workers_*")
	if err != nil {
		return nil, fmt.Errorf("creating worker temp dir: %w", err)
	}

	workers := make([]*WorkerFile, M)
	for i := uint64(0); i < M; i++ {
		path := fmt.Sprintf("%s/worker_%d.csv", tmpDir, i)
		fd, err := os.Create(path)
		if err != nil {
		
			for j := uint64(0); j < i; j++ {
				workers[j].Close()
			}
			os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("creating worker file %d: %w", i, err)
		}
		workers[i] = &WorkerFile{File: fd}
	}

	// Determine batch size from available RAM once (reused by all goroutines)
	batchSize := batchSizeFromRAM(256)

	var wg sync.WaitGroup
	errCh := make(chan error, len(csvFiles))

	for _, csvFile := range csvFiles {
		wg.Add(1)
		go func(f *os.File) {
			defer wg.Done()

			reader := csv.NewReader(f)
			reader.ReuseRecord = true // reduces allocations during streaming

			batch := make([][]string, 0, batchSize)

			flushBatch := func() error {
				if len(batch) == 0 {
					return nil
				}
				mask := randomBitmask(M)
				selected := setWorkers(mask, M)
				if err := distributeRows(batch, workers, selected); err != nil {
					return err
				}
				batch = batch[:0]
				return nil
			}

			for {
				record, err := reader.Read()
				if err == io.EOF {
					break
				}
				if err != nil {
					errCh <- fmt.Errorf("reading csv %q: %w", f.Name(), err)
					return
				}

				// ReuseRecord means we must copy the record before batching
				row := make([]string, len(record))
				copy(row, record)
				batch = append(batch, row)

				if len(batch) >= batchSize {
					if err := flushBatch(); err != nil {
						errCh <- err
						return
					}
				}
			}

			// Flush remaining rows
			if err := flushBatch(); err != nil {
				errCh <- err
			}
		}(csvFile)
	}

	wg.Wait()
	close(errCh)

	// Collect any errors from goroutines
	for e := range errCh {
		if e != nil {
			// Close all workers before returning error
			for _, w := range workers {
				w.Close()
			}
			return nil, e
		}
	}

	return workers, nil
}
