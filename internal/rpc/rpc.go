package rpc

// This package provides the communication layer between Master and Workers.
// Since we're running in a local environment with goroutines, we use direct
// function calls rather than network RPC. The communication pattern is:
//
// Worker -> Master.RequestTask() -> Task
// Worker -> Master.ReportCompletion(Task) -> error
//
// All communication is thread-safe through mutexes in the Master.
// In a distributed system, this would be replaced with actual RPC calls
// over the network (e.g., using Go's net/rpc package).

