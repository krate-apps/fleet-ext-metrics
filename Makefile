.PHONY: build pack
build:
	mkdir -p bin
	go build -trimpath -o bin/metrics-worker ./cmd/metrics-worker

pack:
	bash scripts/pack.sh dist
