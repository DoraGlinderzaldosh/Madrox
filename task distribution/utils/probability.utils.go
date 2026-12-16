package utils

import (
	"fmt"
	"math/rand"
)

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

func sampleWorker(cdf []float64, rng *rand.Rand) int {
	r := rng.Float64()
	for i, c := range cdf {
		if r < c {
			return i
		}
	}
	return len(cdf) - 1
}
