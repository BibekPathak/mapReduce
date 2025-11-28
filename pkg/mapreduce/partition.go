package mapreduce

import (
	"hash/fnv"
)

// ihash returns a hash value for the given key
// This is used to partition keys across reducers
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// PartitionKey determines which reducer should handle a given key
// Uses hash(key) % nReduce to ensure consistent partitioning
func PartitionKey(key string, nReduce int) int {
	return ihash(key) % nReduce
}

