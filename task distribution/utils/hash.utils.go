package utils

import "hash/fnv"

func hashFileToDispatcher(name string, D uint64) uint64 {
	h := fnv.New64a()
	h.Write([]byte(name))
	return h.Sum64() % D
}
