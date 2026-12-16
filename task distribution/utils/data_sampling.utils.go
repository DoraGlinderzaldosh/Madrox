package utils

import (
	"encoding/csv"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand"
	"os"
	"sync"
)

// WorkerFile wraps an output file and a buffered channel of row batches.
// One dedicated goroutine per WorkerFile drains the channel and writes to the file.
type WorkerFile struct {
	File  *os.File
	Ch    chan [][]string
	Count uint64
}

func (w *WorkerFile) Close() error {
	return w.File.Close()
}

func batchSizeFromBudget(ramBudgetBytes, avgRowBytes uint64) int {
	if avgRowBytes == 0 {
		avgRowBytes = 256
	}
	size := ramBudgetBytes / avgRowBytes
	if size < 100 {
		size = 100
	}
	if size > 1_000_000 {
		size = 1_000_000
	}
	return int(size)
}

// buildCDF normalizes weights and builds a cumulative distribution function.
// Raw AHP scores are accepted — normalization is done internally.
func buildCDF(weights []float64) ([]float64, error) {
	var sum float64
	for _, w := range weights {
		if w < 0 {
			return nil, fmt.Errorf("weights must be non-negative")
		}
		sum += w
	}
	if sum == 0 {
		return nil, fmt.Errorf("weights must not all be zero")
	}
	cdf := make([]float64, len(weights))
	var cumulative float64
	for i, w := range weights {
		cumulative += w / sum
		cdf[i] = cumulative
	}
	return cdf, nil
}

// sampleWorker picks a worker index using the prebuilt CDF and a random float.
func sampleWorker(cdf []float64, rng *rand.Rand) int {
	r := rng.Float64()
	for i, c := range cdf {
		if r < c {
			return i
		}
	}
	return len(cdf) - 1
}

// hashFileToDispatcher maps a CSV filename to one of D dispatchers via FNV hash.
func hashFileToDispatcher(name string, D uint64) uint64 {
	h := fnv.New64a()
	h.Write([]byte(name))
	return h.Sum64() % D
}

// ConvertIID streams rows from csvFiles, distributes them across M worker
// output files using D dispatcher goroutines with weighted random worker selection.
//
// Parameters:
//   - M             : number of worker output files
//   - D             : number of dispatcher goroutines
//   - ramBudgetBytes: memory budget sizing each dispatcher's input channel
//   - K             : dispatcher accumulation threshold before a dispatch round
//   - weights       : per-worker selection probabilities (raw scores, normalized internally)
func ConvertIID(csvFiles []*os.File, M, D uint64, ramBudgetBytes uint64, K int, weights []float64) ([]*WorkerFile, error) {
	if M == 0 {
		return nil, fmt.Errorf("M must be at least 1")
	}
	if D == 0 {
		return nil, fmt.Errorf("D must be at least 1")
	}
	if len(csvFiles) == 0 {
		return nil, fmt.Errorf("no csv files provided")
	}
	if ramBudgetBytes == 0 {
		return nil, fmt.Errorf("ramBudgetBytes must be greater than 0")
	}
	if K <= 0 {
		return nil, fmt.Errorf("K must be at least 1")
	}
	if uint64(len(weights)) != M {
		return nil, fmt.Errorf("weights length must equal M")
	}

	cdf, err := buildCDF(weights)
	if err != nil {
		return nil, fmt.Errorf("building CDF: %w", err)
	}

	const workerChanCap = 64

	// Create M worker files and their channels.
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
		workers[i] = &WorkerFile{
			File: fd,
			Ch:   make(chan [][]string, workerChanCap),
		}
	}

	// Writer goroutines — one per worker.
	var writerWg sync.WaitGroup
	writerErrCh := make(chan error, M)

	for i := uint64(0); i < M; i++ {
		writerWg.Add(1)
		go func(w *WorkerFile, idx uint64) {
			defer writerWg.Done()
			cw := csv.NewWriter(w.File)
			for batch := range w.Ch {
				for _, row := range batch {
					if err := cw.Write(row); err != nil {
						writerErrCh <- fmt.Errorf("worker %d write: %w", idx, err)
						return
					}
				}
				cw.Flush()
				if err := cw.Error(); err != nil {
					writerErrCh <- fmt.Errorf("worker %d flush: %w", idx, err)
					return
				}
				w.Count += uint64(len(batch))
			}
		}(workers[i], i)
	}

	// D dispatcher input channels — each dispatcher owns one.
	chanCap := batchSizeFromBudget(ramBudgetBytes, 256)
	dispatchChans := make([]chan []string, D)
	for i := uint64(0); i < D; i++ {
		dispatchChans[i] = make(chan []string, chanCap)
	}

	// Dispatcher goroutines — one per channel.
	var dispatcherWg sync.WaitGroup
	for i := uint64(0); i < D; i++ {
		dispatcherWg.Add(1)
		go func(inCh chan []string, id uint64) {
			defer dispatcherWg.Done()

			rng := rand.New(rand.NewSource(rand.Int63()))
			buf := make([][]string, 0, K*2)

			tryDispatch := func() {
				for len(buf) > 0 {
					idx := sampleWorker(cdf, rng)
					w := workers[idx]

					avail := cap(w.Ch) - len(w.Ch)
					if avail <= 0 {
						// Worker full — try another sample next iteration.
						// A single skip avoids hot-spinning on a full worker.
						continue
					}

					send := avail
					if send > len(buf) {
						send = len(buf)
					}

					batch := make([][]string, send)
					copy(batch, buf[:send])
					buf = buf[send:]

					w.Ch <- batch
				}
			}

			for {
				if len(buf) >= K {
					tryDispatch()
					continue
				}

				row, ok := <-inCh
				if !ok {
					// Drain remaining buffer.
					for len(buf) > 0 {
						before := len(buf)
						tryDispatch()
						if len(buf) == before {
							// All sampled workers full — block on a randomly chosen one.
							idx := sampleWorker(cdf, rng)
							w := workers[idx]
							send := cap(w.Ch)
							if send > len(buf) {
								send = len(buf)
							}
							batch := make([][]string, send)
							copy(batch, buf[:send])
							buf = buf[send:]
							w.Ch <- batch
						}
					}
					return
				}

				buf = append(buf, row)
			}
		}(dispatchChans[i], i)
	}

	// Reader goroutines — one per CSV, hashed to a dispatcher.
	var readerWg sync.WaitGroup
	readerErrCh := make(chan error, len(csvFiles))

	for _, csvFile := range csvFiles {
		readerWg.Add(1)
		go func(f *os.File) {
			defer readerWg.Done()
			dispIdx := hashFileToDispatcher(f.Name(), D)
			inCh := dispatchChans[dispIdx]

			r := csv.NewReader(f)
			r.ReuseRecord = true
			for {
				record, err := r.Read()
				if err == io.EOF {
					return
				}
				if err != nil {
					readerErrCh <- fmt.Errorf("reading %q: %w", f.Name(), err)
					return
				}
				row := make([]string, len(record))
				copy(row, record)
				inCh <- row
			}
		}(csvFile)
	}

	// Close dispatcher channels once all readers finish.
	go func() {
		readerWg.Wait()
		for i := uint64(0); i < D; i++ {
			close(dispatchChans[i])
		}
	}()

	// Wait for all dispatchers to drain, then close worker channels.
	dispatcherWg.Wait()

	for _, w := range workers {
		close(w.Ch)
	}

	writerWg.Wait()

	close(readerErrCh)
	close(writerErrCh)

	for e := range readerErrCh {
		if e != nil {
			for _, w := range workers {
				w.Close()
			}
			return nil, e
		}
	}
	for e := range writerErrCh {
		if e != nil {
			for _, w := range workers {
				w.Close()
			}
			return nil, e
		}
	}

	return workers, nil
}
