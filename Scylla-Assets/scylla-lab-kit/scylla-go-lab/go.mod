module scylla-lab

go 1.25.0

require github.com/gocql/gocql v1.7.0

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/klauspost/compress v1.20.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
)

// ScyllaDB fork of gocql: shard-aware, drop-in replacement
replace github.com/gocql/gocql => github.com/scylladb/gocql v1.20.0
