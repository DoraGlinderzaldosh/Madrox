package utils

import (
	"encoding/csv"
	"fmt"
	"io"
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

// ConvertIID streams rows from csvFiles and distributes them across M worker
// output files using a dispatcher with a persistent buffer.
//
// K controls how many rows the dispatcher accumulates before attempting a
// dispatch round. ramBudgetBytes sizes the global channel capacity.
func ConvertIID(csvFiles []*os.File, M uint64, ramBudgetBytes uint64, K int) ([]*WorkerFile, error) {
	if M == 0 {
		return nil, fmt.Errorf("M must be at least 1")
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

	const workerChanCap = 64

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

	globalCh := make(chan []string, batchSizeFromBudget(ramBudgetBytes, 256))

	var readerWg sync.WaitGroup
	readerErrCh := make(chan error, len(csvFiles))

	for _, csvFile := range csvFiles {
		readerWg.Add(1)
		go func(f *os.File) {
			defer readerWg.Done()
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
				globalCh <- row
			}
		}(csvFile)
	}

	go func() {
		readerWg.Wait()
		close(globalCh)
	}()

	dispatchDone := make(chan struct{})

	go func() {
		defer close(dispatchDone)

		buf := make([][]string, 0, K*2)
		rrIdx := uint64(0)

		tryDispatch := func() {
			for attempt := uint64(0); attempt < M && len(buf) > 0; attempt++ {
				w := workers[rrIdx%M]
				rrIdx++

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

			row, ok := <-globalCh
			if !ok {
				// Drain remaining buffer after all readers finish.
				for len(buf) > 0 {
					before := len(buf)
					tryDispatch()
					if len(buf) == before {
						// All worker channels full — block on next RR worker.
						w := workers[rrIdx%M]
						rrIdx++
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
	}()

	<-dispatchDone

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
