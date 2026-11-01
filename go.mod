module github.com/kamalyes/go-distsaga-redis-adapter

go 1.25.0

require (
	github.com/alicebob/miniredis/v2 v2.38.0
	github.com/kamalyes/go-distsaga v0.0.0-20260609043723-70d6c82fc312
	github.com/kamalyes/go-logger v0.10.0
	github.com/redis/go-redis/v9 v9.7.3
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/kamalyes/go-argus v0.5.1 // indirect
	github.com/kamalyes/go-toolbox v0.19.2 // indirect
	github.com/yuin/gopher-lua v1.1.1 // indirect
	go.opentelemetry.io/otel v1.44.0 // indirect
	go.opentelemetry.io/otel/trace v1.44.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/sys v0.46.0 // indirect
	google.golang.org/grpc v1.81.1 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

// 本地开发替换
// replace github.com/kamalyes/go-distsaga => ../go-distsaga
