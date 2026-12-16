package utils

import (
	"encoding/csv"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sync"
)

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

func createWorkers(M uint64, tmpDir string) ([]*WorkerFile, error) {
	const workerChanCap = 64
	workers := make([]*WorkerFile, M)
	for i := uint64(0); i < M; i++ {
		path := fmt.Sprintf("%s/worker_%d.csv", tmpDir, i)
		fd, err := os.Create(path)
		if err != nil {
			for j := uint64(0); j < i; j++ {
				workers[j].Close()
			}
			return nil, fmt.Errorf("creating worker file %d: %w", i, err)
		}
		workers[i] = &WorkerFile{
			File: fd,
			Ch:   make(chan [][]string, workerChanCap),
		}
	}
	return workers, nil
}

func launchWriters(workers []*WorkerFile) (*sync.WaitGroup, chan error) {
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for i, w := range workers {
		wg.Add(1)
		go func(w *WorkerFile, idx int) {
			defer wg.Done()
			cw := csv.NewWriter(w.File)
			for batch := range w.Ch {
				for _, row := range batch {
					if err := cw.Write(row); err != nil {
						errCh <- fmt.Errorf("worker %d write: %w", idx, err)
						return
					}
				}
				cw.Flush()
				if err := cw.Error(); err != nil {
					errCh <- fmt.Errorf("worker %d flush: %w", idx, err)
					return
				}
				w.Count += uint64(len(batch))
			}
		}(w, i)
	}
	return &wg, errCh
}

func launchDispatchers(D uint64, dispatchChans []chan []string, workers []*WorkerFile, cdf []float64, K int) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := uint64(0); i < D; i++ {
		wg.Add(1)
		go func(inCh chan []string) {
			defer wg.Done()

			rng := rand.New(rand.NewSource(rand.Int63()))
			buf := make([][]string, 0, K*2)

			tryDispatch := func() {
				for len(buf) > 0 {
					idx := sampleWorker(cdf, rng)
					w := workers[idx]
					avail := cap(w.Ch) - len(w.Ch)
					if avail <= 0 {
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
					for len(buf) > 0 {
						before := len(buf)
						tryDispatch()
						if len(buf) == before {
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
		}(dispatchChans[i])
	}
	return &wg
}

func launchReaders(csvFiles []*os.File, D uint64, dispatchChans []chan []string) (*sync.WaitGroup, chan error) {
	var wg sync.WaitGroup
	errCh := make(chan error, len(csvFiles))
	for _, f := range csvFiles {
		wg.Add(1)
		go func(f *os.File) {
			defer wg.Done()
			inCh := dispatchChans[hashFileToDispatcher(f.Name(), D)]
			r := csv.NewReader(f)
			r.ReuseRecord = true
			for {
				record, err := r.Read()
				if err == io.EOF {
					return
				}
				if err != nil {
					errCh <- fmt.Errorf("reading %q: %w", f.Name(), err)
					return
				}
				row := make([]string, len(record))
				copy(row, record)
				inCh <- row
			}
		}(f)
	}
	return &wg, errCh
}

// ConvertIID streams rows from csvFiles and distributes them across M worker
// output files using D dispatcher goroutines with weighted random worker selection.
// weights accepts raw AHP scores and normalizes them internally.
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

	tmpDir, err := os.MkdirTemp("", "iid_workers_*")
	if err != nil {
		return nil, fmt.Errorf("creating worker temp dir: %w", err)
	}

	workers, err := createWorkers(M, tmpDir)
	if err != nil {
		os.RemoveAll(tmpDir)
		return nil, err
	}

	writerWg, writerErrCh := launchWriters(workers)

	chanCap := batchSizeFromBudget(ramBudgetBytes, 256)
	dispatchChans := make([]chan []string, D)
	for i := uint64(0); i < D; i++ {
		dispatchChans[i] = make(chan []string, chanCap)
	}

	dispatcherWg := launchDispatchers(D, dispatchChans, workers, cdf, K)
	readerWg, readerErrCh := launchReaders(csvFiles, D, dispatchChans)

	go func() {
		readerWg.Wait()
		for i := uint64(0); i < D; i++ {
			close(dispatchChans[i])
		}
	}()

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
