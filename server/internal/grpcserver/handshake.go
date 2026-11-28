package grpcserver

import (
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/internal/protocol"
)

// Handshake is immutable host-identity metadata supplied by the
// server composition root. RuntimeVersion belongs to host identity, not UAPI Version.
type Handshake struct {
	RuntimeName       string
	RuntimeVersion    string
	RuntimeInstanceID string
}

func protocolInfo() *wirev1.ProtocolInfo {
	return &wirev1.ProtocolInfo{Name: protocol.Name, Version: protocol.Version}
}

func runtimeIdentity(value Handshake) *wirev1.RuntimeIdentity {
	if value.RuntimeName == "" {
		return nil
	}

	return &wirev1.RuntimeIdentity{
		Name: value.RuntimeName, Version: value.RuntimeVersion, InstanceId: value.RuntimeInstanceID,
	}
}
