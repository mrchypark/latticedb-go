module github.com/mrchypark/latticedb-go/conformance/go

go 1.27

toolchain go1.27.5

require github.com/mrchypark/latticedb-go v0.0.0

require (
	go.etcd.io/bbolt v1.5.1 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace github.com/mrchypark/latticedb-go => ../..
