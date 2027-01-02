module github.com/babelqueue/babelqueue-go/machinery

go 1.26.0

require (
	github.com/RichardKnop/machinery/v2 v2.6.0
	github.com/babelqueue/babelqueue-go v1.16.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
)

replace github.com/babelqueue/babelqueue-go => ../
