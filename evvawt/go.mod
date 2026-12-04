module go.evvahub.com/partner/evvawt

// A SEPARATE module so that the core SDK keeps its single, small dependency.
go 1.26.0

require (
	go.evvahub.com/partner v0.1.1
	github.com/quic-go/quic-go v0.61.0
	github.com/quic-go/webtransport-go v0.12.0
)

require (
	github.com/coder/websocket v1.8.15 // indirect
	github.com/dunglas/httpsfv v1.1.0 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

// Developed in the same repository.
replace go.evvahub.com/partner => ../
