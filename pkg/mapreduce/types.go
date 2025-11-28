package mapreduce

// KeyValue represents a key-value pair emitted by map functions
type KeyValue struct {
	Key   string
	Value string
}

// MapFunc is the signature for user-provided map functions
// It takes a filename and file contents, returns key-value pairs
type MapFunc func(filename string, contents string) []KeyValue

// ReduceFunc is the signature for user-provided reduce functions
// It takes a key and all its values, returns a single result string
type ReduceFunc func(key string, values []string) string

